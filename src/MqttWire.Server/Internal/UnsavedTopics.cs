namespace MqttWire.Server.Internal;

/// <summary>
/// The topics of an <see cref="MqttTopicRouter"/> whose storage may differ from its memory (the design of the store,
/// 5.3 and 5.4): a table of topics, not a queue of changes, so it grows with the topics and never with the publishes.
/// Each topic has one slot of 32 bytes in one array, linked by index into one of four lines that are each first in,
/// first out: the removals, the messages, and the removals and the messages held back. A topic that waits to be
/// removed is also in a dictionary by its bytes, so that a message set again for it finds its slot.
/// </summary>
/// <remarks>
/// Every member is called with the router's lock of its retained messages held, or from one thread in the tests. It
/// has no lock, no clock and nothing async of its own: the writer of <c>RetainedSaver</c> drives it.
/// </remarks>
internal sealed class UnsavedTopics
{
    /// <summary>
    /// The most topics a round looks at, and the most it holds.
    /// </summary>
    public const int RoundSize = 256;

    /// <summary>
    /// The most failures a slot counts: a round with such a topic in it holds one topic.
    /// </summary>
    public const int MaxFailures = 8;

    /// <summary>
    /// The line of the topics that wait to be removed.
    /// </summary>
    private const int RemovalLine = 0;

    /// <summary>
    /// The line of the topics that wait with a message.
    /// </summary>
    private const int MessageLine = 1;

    /// <summary>
    /// The line of the removals held back, tried one at a time before the messages held back.
    /// </summary>
    private const int HeldRemovalLine = 2;

    /// <summary>
    /// The line of the messages held back, tried one at a time while fewer than <see cref="RoundSize"/> removals are
    /// outstanding.
    /// </summary>
    private const int HeldMessageLine = 3;

    /// <summary>
    /// The slots of a first array.
    /// </summary>
    private const int FirstSlots = 16;

    /// <summary>
    /// The most slots an empty table keeps: a larger array is let go when the last slot is freed.
    /// </summary>
    private const int KeptSlots = 1_024;

    /// <summary>
    /// The first slot of each line, or -1.
    /// </summary>
    private readonly int[] _heads = [-1, -1, -1, -1];

    /// <summary>
    /// The last slot of each line, or -1.
    /// </summary>
    private readonly int[] _tails = [-1, -1, -1, -1];

    /// <summary>
    /// The slots of the round that is in progress, in the order they were taken.
    /// </summary>
    private readonly List<int> _round = new(RoundSize);

    /// <summary>
    /// The slots; those past <see cref="_used"/> were never handed out.
    /// </summary>
    private UnsavedTopic[] _slots = [];

    /// <summary>
    /// The number of slots of <see cref="_slots"/> ever handed out: below it, a slot is in use or free.
    /// </summary>
    private int _used;

    /// <summary>
    /// The first free slot, or -1; each free slot names the next in <see cref="UnsavedTopic.Next"/>.
    /// </summary>
    private int _free = -1;

    /// <summary>
    /// The slots in use. Written with a volatile write, so that it can be read with no lock.
    /// </summary>
    private int _count;

    /// <summary>
    /// The slots in the two lines of the topics held back.
    /// </summary>
    private int _heldBackCount;

    /// <summary>
    /// The slot of every topic that has no message, by its bytes: those that wait to be removed, in a round, or held
    /// back. Its count is the number of removals that are outstanding. Made at the first removal.
    /// </summary>
    private Dictionary<byte[], int>? _removed;

    /// <summary>
    /// Gets the number of topics in the table: waiting, held back or in the round. A volatile read, valid with no
    /// lock.
    /// </summary>
    public int Count => Volatile.Read(ref _count);

    /// <summary>
    /// Gets a value indicating whether a round can take a topic now: a removal waits, or a message waits while fewer
    /// than <see cref="RoundSize"/> removals are outstanding. The topics held back are not counted.
    /// </summary>
    public bool HasWaiting =>
        _heads[RemovalLine] >= 0 || (_heads[MessageLine] >= 0 && RemovalCount < RoundSize);

    /// <summary>
    /// Gets a value indicating whether a topic is held back and waits for its try.
    /// </summary>
    public bool HasHeldBack => _heldBackCount > 0;

    /// <summary>
    /// Gets a value indicating whether a try can take a topic held back now: a removal is held back, or a message is
    /// while fewer than <see cref="RoundSize"/> removals are outstanding. When it is <see langword="false"/> and a
    /// topic is held back, the try waits for the rounds to save removals, not for a time.
    /// </summary>
    public bool CanTakeHeldBack =>
        _heads[HeldRemovalLine] >= 0 || (_heads[HeldMessageLine] >= 0 && RemovalCount < RoundSize);

    /// <summary>
    /// Gets how many topics are held back.
    /// </summary>
    public int HeldBackCount => _heldBackCount;

    /// <summary>
    /// Gets the length of the array of slots, for the tests: 0 once it was let go.
    /// </summary>
    internal int Capacity => _slots.Length;

    /// <summary>
    /// Gets the number of removals that are outstanding.
    /// </summary>
    private int RemovalCount => _removed?.Count ?? 0;

    /// <summary>
    /// Marks the topic of a message that was put into the memory. The topic keeps its place when it waits, waits
    /// with the message from now on when it waited to be removed, and is noted as changed when it is in the round.
    /// </summary>
    /// <param name="replaced">
    /// The message the new one replaced, or <see langword="null"/> when the topic had none.
    /// </param>
    /// <param name="message">
    /// The message now in the memory.
    /// </param>
    public void MarkStored(RetainedMessage? replaced, RetainedMessage message)
    {
        int slot = replaced is { UnsavedSlot: > 0 } ? replaced.UnsavedSlot - 1 : -1;
        if (slot < 0 && replaced is null && _removed is { Count: > 0 } removed)
        {
            // A topic that has no message has a slot only while it waits to be removed. A message's topic is never the
            // default value, so its array is set.
            slot = removed.GetValueOrDefault(message.Topic.Array!, -1);
        }

        if (slot < 0)
        {
            // A message that replaced one with no slot replaced one that left the table saved.
            slot = Allocate(message.Topic);
            _slots[slot].State = replaced is null ? UnsavedState.None : UnsavedState.MayBeStored;
            Hold(slot, message);
            Append(slot, MessageLine);
            return;
        }

        ref UnsavedTopic entry = ref _slots[slot];
        UnsavedState line = entry.State & (UnsavedState.Waiting | UnsavedState.HeldBack);
        bool waitsAsRemoval = line == UnsavedState.Waiting && entry.Message is null;
        bool heldAsRemoval = line == (UnsavedState.Waiting | UnsavedState.HeldBack) && entry.Message is null;
        if (entry.Message is null)
        {
            // A slot without a message is a removal, which AddRemoved put in the dictionary; a slot's topic is never
            // the default value.
            _removed!.Remove(entry.Topic.Array!);
        }
        else
        {
            entry.Message.UnsavedSlot = 0;
        }

        Hold(slot, message);
        if (waitsAsRemoval)
        {
            Unlink(slot, RemovalLine);
            Append(slot, MessageLine);
        }
        else if (heldAsRemoval)
        {
            Unlink(slot, HeldRemovalLine);
            Append(slot, HeldMessageLine);
        }
        else if ((entry.State & UnsavedState.InRound) != UnsavedState.None)
        {
            entry.State |= UnsavedState.Changed;
        }
    }

    /// <summary>
    /// Marks the topic of a message that was taken out of the memory, cleared or expired. A message the storage
    /// never had leaves nothing behind; any other is to be removed from the storage.
    /// </summary>
    /// <param name="message">
    /// The message that was taken out.
    /// </param>
    public void MarkTakenOut(RetainedMessage message)
    {
        int slot = message.UnsavedSlot - 1;
        if (slot < 0)
        {
            // A message with no slot left the table saved, or was loaded.
            slot = Allocate(message.Topic);
            _slots[slot].State = UnsavedState.MayBeStored;
            AddRemoved(slot);
            Append(slot, RemovalLine);
            return;
        }

        ref UnsavedTopic entry = ref _slots[slot];
        if ((entry.State & (UnsavedState.Waiting | UnsavedState.HeldBack)) == UnsavedState.Waiting)
        {
            // In the line of the messages.
            Unlink(slot, MessageLine);
            if ((entry.State & UnsavedState.MayBeStored) == UnsavedState.None)
            {
                Free(slot);
                return;
            }

            Drop(slot);
            AddRemoved(slot);
            Append(slot, RemovalLine);
            return;
        }

        // In the round, or held back: it stays in the round, or held back as a removal from now on. It was in a round,
        // so the storage may hold it.
        bool heldBack = (entry.State & UnsavedState.Waiting) != UnsavedState.None;
        if (heldBack)
        {
            Unlink(slot, HeldMessageLine);
        }

        Drop(slot);
        AddRemoved(slot);
        if (heldBack)
        {
            Append(slot, HeldRemovalLine);
        }
        else if ((entry.State & UnsavedState.InRound) != UnsavedState.None)
        {
            entry.State |= UnsavedState.Changed;
        }
    }

    /// <summary>
    /// Notes a topic whose record a load found expired: the storage holds it, and the memory does not.
    /// </summary>
    /// <param name="topic">
    /// The topic; the router's own copy.
    /// </param>
    public void AddLoadedRemoval(MqttTopic topic)
    {
        int slot = Allocate(topic);
        _slots[slot].State = UnsavedState.MayBeStored;
        AddRemoved(slot);
        Append(slot, RemovalLine);
    }

    /// <summary>
    /// Takes a round: looks at the topics that wait, the removals first, and adds what each is to hold to
    /// <paramref name="changes"/>, until <see cref="RoundSize"/> topics were looked at or the round is as large as
    /// the failures of a topic in it allow. Messages are taken only while fewer than <see cref="RoundSize"/> removals
    /// are outstanding. Every message taken may be stored from now on.
    /// </summary>
    /// <param name="changes">
    /// The list the changes are added to; empty. It may stay empty, when every topic looked at was a message the
    /// storage never had and that has expired.
    /// </param>
    /// <param name="time">
    /// The router's clock; read only when a message looked at has a lifetime.
    /// </param>
    /// <param name="expired">
    /// The list the messages found past their lifetime are added to, for the router to take out of the memory with
    /// no mark: the table no longer holds them.
    /// </param>
    public void TakeRound(List<MqttRetainedChange> changes, TimeProvider time, List<RetainedMessage> expired)
    {
        Clock clock = default;
        int limit = RoundSize;
        int line = RemovalLine;
        for (int looked = 0; looked < RoundSize; looked++)
        {
            int slot = _heads[line];
            if (slot < 0 && line == RemovalLine)
            {
                line = MessageLine;
                slot = _heads[line];
            }

            if (slot < 0 || (line == MessageLine && RemovalCount >= RoundSize))
            {
                return;
            }

            int allowed = RoundSize >> _slots[slot].Failures;
            if (_round.Count + 1 > Math.Min(limit, allowed))
            {
                return;
            }

            Unlink(slot, line);
            if (Take(slot, changes, time, expired, ref clock))
            {
                limit = Math.Min(limit, allowed);
            }
        }
    }

    /// <summary>
    /// Takes the try of a topic held back, as a round of one: the first removal held back, or when none is, the first
    /// message held back, which is not taken while <see cref="RoundSize"/> or more removals are outstanding. It looks
    /// at one topic, whatever the length of the lines.
    /// </summary>
    /// <param name="changes">
    /// The list the change is added to; empty. It stays empty when no topic held back can be taken now.
    /// </param>
    /// <param name="time">
    /// The router's clock.
    /// </param>
    /// <param name="expired">
    /// The list a message found past its lifetime is added to.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the topic taken was owed its try by the stop, which it no longer is.
    /// </returns>
    public bool TakeHeldBack(List<MqttRetainedChange> changes, TimeProvider time, List<RetainedMessage> expired)
    {
        int line = HeldRemovalLine;
        int slot = _heads[line];
        if (slot < 0)
        {
            line = HeldMessageLine;
            slot = _heads[line];
            if (slot < 0 || RemovalCount >= RoundSize)
            {
                return false;
            }
        }

        Unlink(slot, line);
        ref UnsavedTopic entry = ref _slots[slot];
        bool owed = (entry.State & UnsavedState.OwedByTheStop) != UnsavedState.None;
        entry.State &= ~UnsavedState.OwedByTheStop;
        Clock clock = default;
        _ = Take(slot, changes, time, expired, ref clock);
        return owed;
    }

    /// <summary>
    /// Notes, when the stop begins, that it owes each topic held back its one try at once. It looks at every topic
    /// held back, once for the stop.
    /// </summary>
    /// <returns>
    /// The number of topics held back that wait.
    /// </returns>
    public int OweEachHeldBackATry()
    {
        for (int line = HeldRemovalLine; line <= HeldMessageLine; line++)
        {
            for (int slot = _heads[line]; slot >= 0; slot = _slots[slot].Next)
            {
                _slots[slot].State |= UnsavedState.OwedByTheStop;
            }
        }

        return _heldBackCount;
    }

    /// <summary>
    /// Completes the round in progress. After a success each topic that the storage now holds as the memory does
    /// leaves the table, and the others wait again at the end of their line, with no failure counted. After a
    /// failure each topic counts one more failure and waits at the end of its line; a round of one holds its topic
    /// back. Nothing about whether the storage may hold a topic changes after a failure: the round may have been
    /// written in part.
    /// </summary>
    /// <param name="succeeded">
    /// Whether the store's call succeeded.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the round held back a topic that was not held back before.
    /// </returns>
    public bool CompleteRound(bool succeeded)
    {
        bool newlyHeld = false;
        bool alone = _round.Count == 1;
        foreach (int slot in _round)
        {
            ref UnsavedTopic entry = ref _slots[slot];
            UnsavedState state = entry.State;
            entry.State = state & ~(UnsavedState.InRound | UnsavedState.SentAsRemoval | UnsavedState.Changed);
            if (succeeded)
            {
                entry.Failures = 0;
                entry.State &= ~UnsavedState.HeldBack;
                if ((state & UnsavedState.SentAsRemoval) != UnsavedState.None)
                {
                    entry.State &= ~UnsavedState.MayBeStored;
                }

                bool same = entry.Message is null
                    ? (state & UnsavedState.SentAsRemoval) != UnsavedState.None
                    : (state & (UnsavedState.SentAsRemoval | UnsavedState.Changed)) == UnsavedState.None;
                if (same)
                {
                    // The storage holds what the memory holds: none after a removal, or the very message sent.
                    Free(slot);
                    continue;
                }

                Append(slot, entry.Message is null ? RemovalLine : MessageLine);
                continue;
            }

            if (entry.Failures < MaxFailures)
            {
                entry.Failures++;
            }

            if (alone || (state & UnsavedState.HeldBack) != UnsavedState.None)
            {
                newlyHeld |= (state & UnsavedState.HeldBack) == UnsavedState.None;
                entry.State |= UnsavedState.HeldBack;
                Append(slot, entry.Message is null ? HeldRemovalLine : HeldMessageLine);
                continue;
            }

            Append(slot, entry.Message is null ? RemovalLine : MessageLine);
        }

        _round.Clear();
        return newlyHeld;
    }

    /// <summary>
    /// Lets the whole table go, at the stop: every message gives up its slot number, and the arrays are dropped.
    /// </summary>
    public void Release()
    {
        for (int i = 0; i < _used; i++)
        {
            if (_slots[i].Message is { } message)
            {
                message.UnsavedSlot = 0;
            }
        }

        _round.Clear();
        _heldBackCount = 0;
        Volatile.Write(ref _count, 0);
        LetGo();
    }

    /// <summary>
    /// Takes a slot that left its line into the round: as a removal when the memory holds no message for it or the
    /// one it holds has expired, as a record of its message otherwise.
    /// </summary>
    /// <param name="slot">
    /// The slot, in no line.
    /// </param>
    /// <param name="changes">
    /// The list its change is added to.
    /// </param>
    /// <param name="time">
    /// The router's clock.
    /// </param>
    /// <param name="expired">
    /// The list an expired message is added to.
    /// </param>
    /// <param name="clock">
    /// The moment of the round, read at the first message with a lifetime.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the slot is in the round; <see langword="false"/> when it was freed, for a message
    /// that expired and that the storage never had.
    /// </returns>
    private bool Take(int slot, List<MqttRetainedChange> changes, TimeProvider time, List<RetainedMessage> expired,
        ref Clock clock)
    {
        ref UnsavedTopic entry = ref _slots[slot];
        RetainedMessage? message = entry.Message;
        if (message is not null && message.ExpiresAt != RetainedMessage.Never
            && message.HasExpiredAt(clock.GetTimestamp(time)))
        {
            expired.Add(message);
            if ((entry.State & UnsavedState.MayBeStored) == UnsavedState.None)
            {
                Free(slot);
                return false;
            }

            Drop(slot);
            AddRemoved(slot);
            message = null;
        }

        if (message is null)
        {
            changes.Add(new MqttRetainedChange(entry.Topic));
            entry.State |= UnsavedState.InRound | UnsavedState.SentAsRemoval;
        }
        else
        {
            DateTimeOffset? expiresAt = message.ExpiresAt == RetainedMessage.Never
                ? null
                : clock.GetUtcNow(time) + time.GetElapsedTime(clock.GetTimestamp(time), message.ExpiresAt);
            changes.Add(new MqttRetainedChange(new MqttRetainedRecord(entry.Topic, message.Payload, message.QoS,
                expiresAt, message.Properties)));

            // From the moment the call is made the storage may hold it, whatever the call's end.
            entry.State |= UnsavedState.InRound | UnsavedState.MayBeStored;
        }

        _round.Add(slot);
        return true;
    }

    /// <summary>
    /// Hands out a free slot for a topic, in no line, with no message and no state.
    /// </summary>
    /// <param name="topic">
    /// The topic.
    /// </param>
    /// <returns>
    /// The slot.
    /// </returns>
    private int Allocate(MqttTopic topic)
    {
        int slot;
        if (_free >= 0)
        {
            slot = _free;
            _free = _slots[slot].Next;
        }
        else
        {
            if (_used == _slots.Length)
            {
                Array.Resize(ref _slots, Math.Max(FirstSlots, _slots.Length * 2));
            }

            slot = _used++;
        }

        _slots[slot] = new UnsavedTopic { Topic = topic, Next = -1, Previous = -1 };
        Volatile.Write(ref _count, _count + 1);
        return slot;
    }

    /// <summary>
    /// Frees a slot that is in no line: its message gives up its number, or its topic leaves the removals. When it
    /// was the last and the array is large, the array is let go.
    /// </summary>
    /// <param name="slot">
    /// The slot.
    /// </param>
    private void Free(int slot)
    {
        ref UnsavedTopic entry = ref _slots[slot];
        if (entry.Message is { } message)
        {
            message.UnsavedSlot = 0;
        }
        else
        {
            // A slot's topic is never the default value.
            _removed?.Remove(entry.Topic.Array!);
        }

        entry = new UnsavedTopic { Next = _free, Previous = -1 };
        _free = slot;
        Volatile.Write(ref _count, _count - 1);
        if (_count == 0 && _slots.Length > KeptSlots)
        {
            LetGo();
        }
    }

    /// <summary>
    /// Drops the arrays of a table that holds nothing.
    /// </summary>
    private void LetGo()
    {
        _slots = [];
        _used = 0;
        _free = -1;
        _removed = null;
        Array.Fill(_heads, -1);
        Array.Fill(_tails, -1);
    }

    /// <summary>
    /// Gives a slot its message.
    /// </summary>
    /// <param name="slot">
    /// The slot.
    /// </param>
    /// <param name="message">
    /// The message the memory holds for its topic.
    /// </param>
    private void Hold(int slot, RetainedMessage message)
    {
        _slots[slot].Message = message;
        message.UnsavedSlot = slot + 1;
    }

    /// <summary>
    /// Takes a slot's message from it: the memory holds none for its topic any more.
    /// </summary>
    /// <param name="slot">
    /// The slot, which holds a message.
    /// </param>
    private void Drop(int slot)
    {
        ref UnsavedTopic entry = ref _slots[slot];

        // The callers drop only a slot that holds a message.
        entry.Message!.UnsavedSlot = 0;
        entry.Message = null;
    }

    /// <summary>
    /// Notes a slot with no message among the outstanding removals.
    /// A slot's topic is never the default value, so its array is set.
    /// </summary>
    /// <param name="slot">
    /// The slot.
    /// </param>
    private void AddRemoved(int slot) =>
        (_removed ??= new Dictionary<byte[], int>(Utf8TopicComparer.Instance)).Add(_slots[slot].Topic.Array!, slot);

    /// <summary>
    /// Puts a slot at the end of a line.
    /// </summary>
    /// <param name="slot">
    /// The slot, in no line.
    /// </param>
    /// <param name="line">
    /// The line.
    /// </param>
    private void Append(int slot, int line)
    {
        ref UnsavedTopic entry = ref _slots[slot];
        int tail = _tails[line];
        entry.Next = -1;
        entry.Previous = tail;
        entry.State |= UnsavedState.Waiting;
        if (tail >= 0)
        {
            _slots[tail].Next = slot;
        }
        else
        {
            _heads[line] = slot;
        }

        _tails[line] = slot;
        if (line >= HeldRemovalLine)
        {
            _heldBackCount++;
        }
    }

    /// <summary>
    /// Takes a slot out of its line.
    /// </summary>
    /// <param name="slot">
    /// The slot.
    /// </param>
    /// <param name="line">
    /// The line it is in.
    /// </param>
    private void Unlink(int slot, int line)
    {
        ref UnsavedTopic entry = ref _slots[slot];
        if (entry.Previous >= 0)
        {
            _slots[entry.Previous].Next = entry.Next;
        }
        else
        {
            _heads[line] = entry.Next;
        }

        if (entry.Next >= 0)
        {
            _slots[entry.Next].Previous = entry.Previous;
        }
        else
        {
            _tails[line] = entry.Previous;
        }

        entry.Next = -1;
        entry.Previous = -1;
        entry.State &= ~UnsavedState.Waiting;
        if (line >= HeldRemovalLine)
        {
            _heldBackCount--;
        }
    }

    /// <summary>
    /// The moment of one round, read from the clock once, at the first message that has a lifetime.
    /// </summary>
    private struct Clock
    {
        /// <summary>
        /// Whether the clock was read.
        /// </summary>
        private bool _read;

        /// <summary>
        /// The timestamp of the router's clock.
        /// </summary>
        private long _timestamp;

        /// <summary>
        /// The wall clock's moment.
        /// </summary>
        private DateTimeOffset _utcNow;

        /// <summary>
        /// Gets the timestamp of the round, read the first time.
        /// </summary>
        /// <param name="time">
        /// The router's clock.
        /// </param>
        /// <returns>
        /// The timestamp.
        /// </returns>
        public long GetTimestamp(TimeProvider time)
        {
            Read(time);
            return _timestamp;
        }

        /// <summary>
        /// Gets the wall clock's moment of the round, read with the timestamp.
        /// </summary>
        /// <param name="time">
        /// The router's clock.
        /// </param>
        /// <returns>
        /// The moment, as UTC.
        /// </returns>
        public DateTimeOffset GetUtcNow(TimeProvider time)
        {
            Read(time);
            return _utcNow;
        }

        /// <summary>
        /// Reads the clock, once.
        /// </summary>
        /// <param name="time">
        /// The router's clock.
        /// </param>
        private void Read(TimeProvider time)
        {
            if (_read)
            {
                return;
            }

            _timestamp = time.GetTimestamp();
            _utcNow = time.GetUtcNow();
            _read = true;
        }
    }
}
