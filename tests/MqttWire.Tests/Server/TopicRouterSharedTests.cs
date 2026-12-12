using System.Text;
using MqttWire.Codec;
using MqttWire.Server;
using MqttWire.Tests.Codec;

namespace MqttWire.Tests.Server;

/// <summary>
/// Tests of the shared subscriptions of <see cref="MqttTopicRouter"/> (the shared subscriptions' design): which
/// shared filters it keeps, how its groups come and go, and that each message to a group goes to one member of it.
/// The connections are real ones of a server over in-memory links, so what the router sends is read from each
/// connection's link.
/// </summary>
public sealed class TopicRouterSharedTests
{
    /// <summary>
    /// The topic most tests send to, which is the one <see cref="ServerPackets.Delivery(ReadOnlySpan{byte})"/> builds
    /// deliveries for.
    /// </summary>
    private const string Topic = "a/b";

    /// <summary>
    /// A shared filter of <see cref="Topic"/>, for the group "g".
    /// </summary>
    private const string Shared = "$share/g/a/b";

    /// <summary>
    /// The payload of the messages the tests send, "hi".
    /// </summary>
    private static readonly byte[] s_hi = "hi"u8.ToArray();

    /// <summary>
    /// Proves that with the option on a shared filter of an exact topic is kept in its group: the member gets a
    /// message to the topic, and the group and its topic are counted, while <c>CountSubscribers</c> and
    /// <c>IsSubscribed</c>, which see plain subscriptions only, do not see it.
    /// </summary>
    [Fact]
    public void Subscribe_SharedFilterWithTheOptionOn_IsKeptInItsGroup()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, Shared, MqttQoS.AtMostOnce);
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        subscribed.ShouldBeTrue();
        taken.ShouldBe(1);
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        router.GroupCount.ShouldBe(1);
        router.TopicCount.ShouldBe(1);
        router.ConnectionCount.ShouldBe(1);
        router.CountSubscribers("a/b"u8).ShouldBe(0);
        router.IsSubscribed(connection, "a/b"u8).ShouldBeFalse();
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that with the option off, its default, a shared filter is not added and changes nothing, as before the
    /// router knew of shared subscriptions.
    /// </summary>
    [Fact]
    public void Subscribe_SharedFilterWithTheOptionOff_ReturnsFalseAndAddsNothing()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions());
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, Shared, MqttQoS.AtMostOnce);
        bool unsubscribed = router.Unsubscribe(connection, Shared);
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        subscribed.ShouldBeFalse();
        unsubscribed.ShouldBeFalse();
        taken.ShouldBe(0);
        link.TakeWritten().ShouldBeEmpty();
        router.GroupCount.ShouldBe(0);
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a shared filter whose topic is not an exact topic, which does not split into a share name and a
    /// topic, or whose topic is itself a shared filter, is not added and changes nothing with the option on.
    /// </summary>
    /// <param name="topicFilter">
    /// The filter.
    /// </param>
    [Theory]
    [InlineData("$share/g/a/+")]
    [InlineData("$share/g/#")]
    [InlineData("$share/g/+/b")]
    [InlineData("$share/g")]
    [InlineData("$share/g/")]
    [InlineData("$share//a/b")]
    [InlineData("$share/g+/a/b")]
    [InlineData("$share/g#/a/b")]
    [InlineData("$share/g/$share/h/a/b")]
    public void Subscribe_SharedFilterThatIsNotOfAnExactTopic_ReturnsFalseAndAddsNothing(string topicFilter)
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (_, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, topicFilter, MqttQoS.AtLeastOnce);
        bool unsubscribed = router.Unsubscribe(connection, topicFilter);

        // Assert
        subscribed.ShouldBeFalse();
        unsubscribed.ShouldBeFalse();
        router.GroupCount.ShouldBe(0);
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a shared subscription that asks for No Local, which MQTT does not allow (MQTT-3.8.3-4), is not
    /// added, so that a host that builds the options itself cannot make one.
    /// </summary>
    [Fact]
    public void Subscribe_SharedFilterWithNoLocal_ReturnsFalseAndAddsNothing()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (_, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, Shared, new MqttSubscribeOptions(MqttQoS.AtMostOnce, noLocal: true));

        // Assert
        subscribed.ShouldBeFalse();
        router.GroupCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the topic of a shared filter is all that follows the share name and its slash: in
    /// <c>$share/g//finance</c> it is <c>/finance</c>, which a message to that topic reaches.
    /// </summary>
    [Fact]
    public void Subscribe_SharedFilterOfATopicThatStartsWithASlash_ReceivesThatTopic()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");

        // Act
        bool subscribed = router.Subscribe(connection, "$share/g//finance", MqttQoS.AtMostOnce);
        int toFinance = router.Publish(MqttTopic.Create("finance"), s_hi, MqttQoS.AtMostOnce);
        int toSlashFinance = router.Publish(MqttTopic.Create("/finance"), s_hi, MqttQoS.AtMostOnce);

        // Assert
        subscribed.ShouldBeTrue();
        toFinance.ShouldBe(0);
        toSlashFinance.ShouldBe(1);
        link.TakeWritten().ShouldBe(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "/finance"u8, packetIdentifier: 0,
            properties: [], s_hi));
    }

    /// <summary>
    /// Proves that one share name on two topics is two groups, each with its own topic, and that a message to one
    /// topic reaches only its group.
    /// </summary>
    [Fact]
    public void Subscribe_OneShareNameOnTwoTopics_MakesTwoGroups()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection ofB, MqttWireConnection first) = Open(harness, "c1");
        (TestConnection ofC, MqttWireConnection second) = Open(harness, "c2");

        // Act
        router.Subscribe(first, "$share/g/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, "$share/g/a/c", MqttQoS.AtMostOnce).ShouldBeTrue();
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        router.GroupCount.ShouldBe(2);
        router.TopicCount.ShouldBe(2);
        taken.ShouldBe(1);
        ofB.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        ofC.TakeWritten().ShouldBeEmpty();
    }

    /// <summary>
    /// Proves that subscribing again to the same shared filter replaces the options of the membership and adds no
    /// second one, and that one UNSUBSCRIBE then removes it, its group and its topic.
    /// </summary>
    [Fact]
    public void Subscribe_SameSharedFilterAgain_ReplacesTheOptions()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        bool again = router.Subscribe(connection, Shared, MqttQoS.AtLeastOnce);
        int taken = router.Publish(Publish(MqttQoS.AtLeastOnce));
        bool unsubscribed = router.Unsubscribe(connection, Shared);
        bool unsubscribedAgain = router.Unsubscribe(connection, Shared);

        // Assert
        again.ShouldBeTrue();
        taken.ShouldBe(1);
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
        unsubscribed.ShouldBeTrue();
        unsubscribedAgain.ShouldBeFalse();
        router.GroupCount.ShouldBe(0);
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that when the last member of a group leaves, the group goes, and its topic stays while it has a plain
    /// subscriber, which still gets the topic's messages; when that one leaves too, the topic goes.
    /// </summary>
    [Fact]
    public void Unsubscribe_LastMemberOfAGroup_RemovesTheGroupAndKeepsThePlainSubscribers()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection memberLink, MqttWireConnection member) = Open(harness, "c1");
        (TestConnection plainLink, MqttWireConnection plain) = Open(harness, "c2");
        router.Subscribe(member, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(plain, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        bool memberLeft = router.Unsubscribe(member, Shared);
        int groupsLeft = router.GroupCount;
        int topicsLeft = router.TopicCount;
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));
        bool plainLeft = router.Unsubscribe(plain, Topic);

        // Assert
        memberLeft.ShouldBeTrue();
        groupsLeft.ShouldBe(0);
        topicsLeft.ShouldBe(1);
        taken.ShouldBe(1);
        memberLink.TakeWritten().ShouldBeEmpty();
        plainLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        plainLeft.ShouldBeTrue();
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that removing a connection that is a member of two groups of a topic and subscribed to it plainly
    /// takes all three away and leaves the other connection's plain subscription and membership as they were.
    /// </summary>
    [Fact]
    public void Remove_ConnectionInTwoGroupsAndSubscribedPlainly_LeavesTheOthers()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection removedLink, MqttWireConnection removed) = Open(harness, "c1");
        (TestConnection otherLink, MqttWireConnection other) = Open(harness, "c2");
        router.Subscribe(removed, "$share/g/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(removed, "$share/h/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(removed, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(other, "$share/g/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(other, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int held = router.Remove(removed);
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert: the other connection gets its plain copy and its group's.
        held.ShouldBe(3);
        taken.ShouldBe(2);
        removedLink.TakeWritten().ShouldBeEmpty();
        otherLink.TakeWritten().ShouldBe([.. ServerPackets.Delivery(s_hi), .. ServerPackets.Delivery(s_hi)]);
        router.GroupCount.ShouldBe(1);
        router.TopicCount.ShouldBe(1);
        router.ConnectionCount.ShouldBe(1);
        router.CountSubscribers("a/b"u8).ShouldBe(1);
    }

    /// <summary>
    /// Proves that removing a connection with nine subscriptions and memberships, held in an array of sixteen
    /// entries, removes every one of them: the routes it empties shrink their own arrays, which never lowers the
    /// number of the connection's entries that the removal walks.
    /// </summary>
    [Fact]
    public void Remove_NineSubscriptionsAndMembershipsInASparseArray_RemovesEveryOne()
    {
        // Arrange: five plain topics and four groups, so the connection's entries grow to sixteen.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (_, MqttWireConnection connection) = Open(harness, "c1");
        for (int i = 0; i < 5; i++)
        {
            router.Subscribe(connection, $"t/{i}", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        for (int i = 0; i < 4; i++)
        {
            router.Subscribe(connection, $"$share/g{i}/t/{i}", MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        // Act
        int removed = router.Remove(connection);

        // Assert
        removed.ShouldBe(9);
        router.GroupCount.ShouldBe(0);
        router.TopicCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that <c>CountSubscribers</c> counts the plain subscribers of a topic only, and reads the same number
    /// throughout while groups of the topic are made and emptied from another thread.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task CountSubscribers_GroupsComeAndGoMeanwhile_CountsThePlainSubscribers()
    {
        // Arrange
        const int plainCount = 3;
        const int rounds = 2_000;
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        for (int i = 0; i < plainCount; i++)
        {
            router.Subscribe(Open(harness, $"p{i}").Connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        }

        MqttWireConnection[] members = [.. Enumerable.Range(0, 4).Select(i => Open(harness, $"m{i}").Connection)];
        string[] filters = ["$share/g/a/b", "$share/h/a/b"];

        // Act: the groups come and go on another thread while this one counts.
        Task changes = Task.Run(() =>
        {
            for (int round = 0; round < rounds; round++)
            {
                foreach (MqttWireConnection member in members)
                {
                    router.Subscribe(member, filters[round % 2], MqttQoS.AtMostOnce);
                }

                foreach (MqttWireConnection member in members)
                {
                    router.Unsubscribe(member, filters[round % 2]);
                }
            }
        });
        List<int> counts = [];
        while (!changes.IsCompleted)
        {
            counts.Add(router.CountSubscribers("a/b"u8));
        }

        await changes.Within("The groups' changes");

        // Assert
        counts.ShouldAllBe(static count => count == plainCount);
        router.CountSubscribers("a/b"u8).ShouldBe(plainCount);
        router.GroupCount.ShouldBe(0);
    }

    /// <summary>
    /// Proves that the router refuses options whose policy is not a member of
    /// <see cref="MqttSharedSubscriptionPolicy"/>, whether or not shared subscriptions are on.
    /// </summary>
    /// <param name="sharedSubscriptions">
    /// Whether shared subscriptions are on.
    /// </param>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Constructor_UndefinedPolicy_Throws(bool sharedSubscriptions)
    {
        // Arrange
        MqttTopicRouterOptions options = new()
        {
            SharedSubscriptions = sharedSubscriptions,
            SharedSubscriptionPolicy = (MqttSharedSubscriptionPolicy)3,
        };

        // Act
        Action create = () => _ = new MqttTopicRouter(options);

        // Assert
        create.ShouldThrow<ArgumentOutOfRangeException>().ParamName.ShouldBe("options");
    }

    /// <summary>
    /// Proves that each message to a group goes to one member of it, in turn: three members get six messages, two
    /// each, in the order they joined.
    /// </summary>
    [Fact]
    public void Publish_ToAGroup_EachMessageGoesToOneMemberInTurn()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        TestConnection[] links = JoinGroup(harness, router, Shared, 3);
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act and assert
        for (int message = 0; message < 6; message++)
        {
            router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(1, $"message {message}");
            for (int i = 0; i < links.Length; i++)
            {
                byte[] expected = i == message % 3 ? delivery : [];
                links[i].TakeWritten().ShouldBe(expected, $"message {message}, member {i}");
            }
        }

        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message to a group carries the Subscription Identifier of the member it goes to, each member
    /// its own and a member without one none, and that a member that subscribes again replaces its identifier
    /// without changing another member's.
    /// </summary>
    [Fact]
    public void Publish_ToAGroupOfMembersWithIdentifiers_TheChosenMemberIsWrittenItsOwn()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection firstLink, MqttWireConnection first) = Open(harness, "m0");
        (TestConnection secondLink, MqttWireConnection second) = Open(harness, "m1");
        (TestConnection thirdLink, MqttWireConnection third) = Open(harness, "m2");
        router.Subscribe(first, Shared, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 7))
            .ShouldBeTrue();
        router.Subscribe(second, Shared, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 128))
            .ShouldBeTrue();
        router.Subscribe(third, Shared, new MqttSubscribeOptions(MqttQoS.AtMostOnce)).ShouldBeTrue();

        // Act: three messages, one to each member in turn; then the first member subscribes again, and three more.
        for (int message = 0; message < 3; message++)
        {
            router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(1, $"message {message}");
        }

        byte[] firstBefore = firstLink.TakeWritten();
        router.Subscribe(first, Shared, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 9))
            .ShouldBeTrue();
        for (int message = 3; message < 6; message++)
        {
            router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(1, $"message {message}");
        }

        // Assert
        byte[] ofTheSecond = ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x80, 0x01], s_hi);
        firstBefore.ShouldBe(ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x07], s_hi));
        firstLink.TakeWritten().ShouldBe(
            ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x09], s_hi));
        secondLink.TakeWritten().ShouldBe([.. ofTheSecond, .. ofTheSecond]);
        thirdLink.TakeWritten().ShouldBe([.. ServerPackets.Delivery(s_hi), .. ServerPackets.Delivery(s_hi)]);
        router.GroupCount.ShouldBe(1);
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a connection that is a plain subscriber of a topic and a member of a group on it gets two copies
    /// of a message, one for each subscription, each with that subscription's Subscription Identifier and at that
    /// subscription's QoS (MQTT-3.3.4-5).
    /// </summary>
    [Fact]
    public void Publish_ConnectionSubscribedPlainlyAndInAGroup_GetsACopyWithEachIdentifier()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, "a/b", new MqttSubscribeOptions(MqttQoS.AtLeastOnce, subscriptionIdentifier: 7))
            .ShouldBeTrue();
        router.Subscribe(connection, Shared, new MqttSubscribeOptions(MqttQoS.AtMostOnce, subscriptionIdentifier: 9))
            .ShouldBeTrue();

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtLeastOnce));

        // Assert
        taken.ShouldBe(2);
        link.TakeWritten().ShouldBe(
        [
            .. ServerPackets.BuildPublish(MqttQoS.AtLeastOnce, "a/b"u8, 1, [0x0B, 0x07], s_hi),
            .. ServerPackets.BuildPublish(MqttQoS.AtMostOnce, "a/b"u8, 0, [0x0B, 0x09], s_hi),
        ]);
    }

    /// <summary>
    /// Proves that the turn stays even after a member left: of three members, when the second leaves, the first and
    /// the third take the next four messages in turn, two each, and the empty slot gives neither an extra one.
    /// </summary>
    [Fact]
    public void Publish_AMemberLeft_TheOthersStillTakeTurns()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        TestConnection[] links = JoinGroup(harness, router, Shared, 3);
        router.Unsubscribe(links[1].Connection.ShouldNotBeNull(), Shared).ShouldBeTrue();
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act and assert
        for (int message = 0; message < 4; message++)
        {
            router.Publish(Publish(MqttQoS.AtMostOnce)).ShouldBe(1, $"message {message}");
            int expectedMember = message % 2 == 0 ? 0 : 2;
            for (int i = 0; i < links.Length; i++)
            {
                byte[] expected = i == expectedMember ? delivery : [];
                links[i].TakeWritten().ShouldBe(expected, $"message {message}, member {i}");
            }
        }
    }

    /// <summary>
    /// Proves that a message to a topic with two groups and plain subscribers goes to one member of each group and
    /// to every plain subscriber, and that the count is the number of deliveries.
    /// </summary>
    [Fact]
    public void Publish_TwoGroupsAndPlainSubscribers_OneCopyPerGroupAndOnePerPlainSubscriber()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        TestConnection[] workers = JoinGroup(harness, router, "$share/workers/a/b", 2);
        TestConnection[] audit = JoinGroup(harness, router, "$share/audit/a/b", 2, firstId: 2);
        (TestConnection firstPlain, MqttWireConnection first) = Open(harness, "p1");
        (TestConnection secondPlain, MqttWireConnection second) = Open(harness, "p2");
        router.Subscribe(first, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(second, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] delivery = ServerPackets.Delivery(s_hi);

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        taken.ShouldBe(4);
        workers[0].TakeWritten().ShouldBe(delivery);
        workers[1].TakeWritten().ShouldBeEmpty();
        audit[0].TakeWritten().ShouldBe(delivery);
        audit[1].TakeWritten().ShouldBeEmpty();
        firstPlain.TakeWritten().ShouldBe(delivery);
        secondPlain.TakeWritten().ShouldBe(delivery);
    }

    /// <summary>
    /// Proves the overlap of MQTT 4.8.2: a connection subscribed to a topic plainly and through two groups gets one
    /// copy for each, each at the lower of the message's QoS and that subscription's grant, and the count is 3.
    /// </summary>
    [Fact]
    public void Publish_ConnectionSubscribedPlainlyAndInTwoGroups_GetsOneCopyForEach()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        router.Subscribe(connection, "$share/workers/a/b", MqttQoS.AtLeastOnce).ShouldBeTrue();
        router.Subscribe(connection, "$share/audit/a/b", MqttQoS.ExactlyOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(Publish(MqttQoS.ExactlyOnce));

        // Assert
        taken.ShouldBe(3);
        link.TakeWritten().ShouldBe(
        [
            .. ServerPackets.Delivery(s_hi),
            .. ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi),
            .. ServerPackets.Delivery(MqttQoS.ExactlyOnce, packetIdentifier: 2, s_hi),
        ]);
    }

    /// <summary>
    /// Proves that a member gets a message at the lower of its QoS and the QoS it was granted: a QoS 2 message to a
    /// member granted QoS 1 is sent at QoS 1, and a QoS 0 message to it at QoS 0.
    /// </summary>
    [Fact]
    public void Publish_ToAGroup_LowerOfThePublishAndTheGrantIsTheQoSUsed()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Shared, MqttQoS.AtLeastOnce).ShouldBeTrue();

        // Act
        int high = router.Publish(Publish(MqttQoS.ExactlyOnce));
        byte[] highWritten = link.TakeWritten();
        int low = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        high.ShouldBe(1);
        low.ShouldBe(1);
        highWritten.ShouldBe(ServerPackets.Delivery(MqttQoS.AtLeastOnce, packetIdentifier: 1, s_hi));
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that a member that asked for Retain As Published is sent the retain flag of a message, and a member of
    /// another group that did not ask for it is not.
    /// </summary>
    [Fact]
    public void Publish_RetainedMessageToGroups_RetainAsPublishedIsEachMembersOwn()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection asPublishedLink, MqttWireConnection asPublished) = Open(harness, "c1");
        (TestConnection plainLink, MqttWireConnection plain) = Open(harness, "c2");
        router.Subscribe(asPublished, "$share/g/a/b", new MqttSubscribeOptions(MqttQoS.AtMostOnce,
            retainAsPublished: true)).ShouldBeTrue();
        router.Subscribe(plain, "$share/h/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();
        byte[] retained = ServerPackets.Delivery(s_hi);
        retained[0] |= 0x01;

        // Act
        int taken = router.Publish(new MqttPublish("a/b"u8, s_hi, MqttQoS.AtMostOnce, retain: true));

        // Assert
        taken.ShouldBe(2);
        asPublishedLink.TakeWritten().ShouldBe(retained);
        plainLink.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that the connection named as the exception is passed over as a member, and the next member takes the
    /// message; and that a group whose only member is the exception sends it to nobody without counting a drop,
    /// since no member was tried.
    /// </summary>
    [Fact]
    public void Publish_ExceptAMember_TheNextMemberTakesIt()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        TestConnection[] links = JoinGroup(harness, router, Shared, 2);
        MqttWireConnection first = links[0].Connection.ShouldNotBeNull();
        router.Subscribe(first, "$share/alone/a/b", MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce), except: first);

        // Assert
        taken.ShouldBe(1);
        links[0].TakeWritten().ShouldBeEmpty();
        links[1].TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a member that has ended and was not removed yet is passed over and the next takes the message;
    /// and that when every member has ended, the message is sent to nobody, is not counted, and is counted as
    /// dropped.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_MembersThatEnded_ArePassedOverOrTheMessageIsDropped()
    {
        // Arrange: the host of this test never calls Remove, so the ended connections are still members.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        TestConnection[] links = JoinGroup(harness, router, Shared, 2);
        links[0].Deliver(Hex.Parse("E0 00"));
        await links[0].RunEnded();

        // Act
        int whileOneIsLeft = router.Publish(Publish(MqttQoS.AtMostOnce));
        byte[] toTheOneLeft = links[1].TakeWritten();
        links[1].Deliver(Hex.Parse("E0 00"));
        await links[1].RunEnded();
        int whenNoneIsLeft = router.Publish(Publish(MqttQoS.AtMostOnce));

        // Assert
        whileOneIsLeft.ShouldBe(1);
        toTheOneLeft.ShouldBe(ServerPackets.Delivery(s_hi));
        whenNoneIsLeft.ShouldBe(0);
        router.SharedMessagesDropped.ShouldBe(1);
    }

    /// <summary>
    /// Proves that a member too far behind is closed by the attempt, as a plain subscriber is, and the next member
    /// takes the message: the first member's writes are held and it holds the most messages it may, so the message
    /// evicts it.
    /// </summary>
    /// <returns>
    /// A task that completes when the test has run.
    /// </returns>
    [Fact]
    public async Task Publish_MemberTooFarBehind_IsEvictedAndTheNextTakesIt()
    {
        // Arrange: one message being written and one waiting is all a connection may hold.
        ServerHarness harness = ServerHarness.Create(static options => options.MaxOutgoingMessages = 1);
        MqttTopicRouter router = SharedRouter();
        TestConnection[] links = JoinGroup(harness, router, Shared, 2);
        MqttWireConnection behind = links[0].Connection.ShouldNotBeNull();
        links[0].Link.HoldWrites();
        behind.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);
        behind.TrySend(ServerHarness.Topic, s_hi, MqttQoS.AtMostOnce).ShouldBe(MqttSendResult.Taken);

        // Act
        int taken = router.Publish(Publish(MqttQoS.AtMostOnce));
        bool aborted = links[0].Link.IsAborted;
        links[0].CompleteHeldWrites(new IOException("The socket was aborted."));
        await links[0].RunEnded();

        // Assert
        taken.ShouldBe(1);
        aborted.ShouldBeTrue();
        links[1].TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a message whose lifetime passes while it is sent stops at a group as at a plain subscriber: the
    /// first plain subscriber's write moves the clock past the lifetime, so the group's member is not sent it, no
    /// other member is tried, no drop is counted, and the plain subscriber after the group is not sent it either.
    /// </summary>
    [Fact]
    public void Publish_LifetimePassesBeforeTheGroup_StopsTheFanOutAtTheGroup()
    {
        // Arrange: the router's clock and the server's are one clock, as a host's are.
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = new(new MqttTopicRouterOptions { SharedSubscriptions = true }, harness.Time);
        (TestConnection beforeLink, MqttWireConnection before) = Open(harness, "p1");
        router.Subscribe(before, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        TestConnection[] members = JoinGroup(harness, router, Shared, 2);
        (TestConnection afterLink, MqttWireConnection after) = Open(harness, "p2");
        router.Subscribe(after, Topic, MqttQoS.AtMostOnce).ShouldBeTrue();
        beforeLink.Link.Writing = _ => harness.Time.Advance(TimeSpan.FromSeconds(6));

        // Act
        int taken = router.Publish(MqttTopic.Create(Topic), s_hi, MqttQoS.AtMostOnce, TimeSpan.FromSeconds(5),
            properties: default);

        // Assert
        taken.ShouldBe(1);
        beforeLink.TakeWritten().ShouldNotBeEmpty();
        members[0].TakeWritten().ShouldBeEmpty();
        members[1].TakeWritten().ShouldBeEmpty();
        afterLink.TakeWritten().ShouldBeEmpty();
        router.SharedMessagesDropped.ShouldBe(0);
    }

    /// <summary>
    /// Proves that a shared subscription is sent no retained message (MQTT 5, 3.8.4), while a plain subscription to
    /// the same topic is.
    /// </summary>
    [Fact]
    public void Subscribe_SharedFilterOfARetainedTopic_IsSentNoRetainedMessage()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection memberLink, MqttWireConnection member) = Open(harness, "c1");
        (TestConnection plainLink, MqttWireConnection plain) = Open(harness, "c2");
        router.Retain(new MqttPublish("a/b"u8, s_hi, MqttQoS.AtMostOnce, retain: true)).ShouldBe(MqttRetainResult.Stored);

        // Act
        bool memberSubscribed = router.Subscribe(member, Shared, MqttQoS.AtMostOnce);
        bool plainSubscribed = router.Subscribe(plain, Topic, MqttQoS.AtMostOnce);

        // Assert
        memberSubscribed.ShouldBeTrue();
        plainSubscribed.ShouldBeTrue();
        memberLink.TakeWritten().ShouldBeEmpty();
        plainLink.TakeWritten().ShouldNotBeEmpty();
    }

    /// <summary>
    /// Proves that <c>PublishFrom</c> may pick the publisher as the member of a group: No Local, which keeps a
    /// publish from its own client, is not allowed on a shared subscription, so the publisher's own membership takes
    /// its message.
    /// </summary>
    [Fact]
    public void PublishFrom_PublisherIsTheOnlyMember_TakesItsOwnMessage()
    {
        // Arrange
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection link, MqttWireConnection connection) = Open(harness, "c1");
        router.Subscribe(connection, Shared, MqttQoS.AtMostOnce).ShouldBeTrue();

        // Act
        int taken = router.PublishFrom(connection, Publish(MqttQoS.AtMostOnce));

        // Assert
        taken.ShouldBe(1);
        link.TakeWritten().ShouldBe(ServerPackets.Delivery(s_hi));
    }

    /// <summary>
    /// Proves that the table agrees with a simple model through 20,000 random steps over 24 connections, 3 topics
    /// and 2 share names: subscribing plainly and to a group (also again), unsubscribing either, removing a
    /// connection and publishing. After every step the counts match; every publish reaches each plain subscriber
    /// once and one member of each group, so the count is the model's subscribers and groups; and no connection gets
    /// more copies than it has subscriptions to the topic. The order is fixed by a seed, so a failure repeats.
    /// </summary>
    [Fact]
    public void Changes_RandomOrderWithGroups_AgreeWithAModel()
    {
        // Arrange
        const int connectionCount = 24;
        const int topicCount = 3;
        const int shareCount = 2;
        const int steps = 20_000;
        Random random = new(44);
        ServerHarness harness = ServerHarness.Create();
        MqttTopicRouter router = SharedRouter();
        (TestConnection Link, MqttWireConnection Connection)[] connections = new (TestConnection, MqttWireConnection)[connectionCount];
        for (int i = 0; i < connectionCount; i++)
        {
            connections[i] = Open(harness, $"c{i}");
        }

        string[] topics = [.. Enumerable.Range(0, topicCount).Select(static t => $"t/{t}")];
        byte[][] utf8Topics = [.. topics.Select(static topic => Encoding.UTF8.GetBytes(topic))];
        MqttTopic[] encodedTopics = [.. topics.Select(static topic => MqttTopic.Create(topic))];
        byte[][] deliveries = [.. utf8Topics.Select(static topic => ServerPackets.BuildPublish(MqttQoS.AtMostOnce, topic,
            packetIdentifier: 0, properties: [], s_hi))];

        // The model: for each topic, its plain subscribers, and the members of each share name's group.
        HashSet<int>[] plain = [.. Enumerable.Range(0, topicCount).Select(static _ => new HashSet<int>())];
        HashSet<int>[,] groups = new HashSet<int>[topicCount, shareCount];
        for (int t = 0; t < topicCount; t++)
        {
            for (int s = 0; s < shareCount; s++)
            {
                groups[t, s] = [];
            }
        }

        // Act and assert
        for (int step = 0; step < steps; step++)
        {
            int c = random.Next(connectionCount);
            int t = random.Next(topicCount);
            int s = random.Next(shareCount + 1) - 1;
            string filter = s < 0 ? topics[t] : $"$share/s{s}/{topics[t]}";
            HashSet<int> model = s < 0 ? plain[t] : groups[t, s];
            MqttWireConnection connection = connections[c].Connection;
            switch (random.Next(10))
            {
                case < 4:
                    router.Subscribe(connection, filter, MqttQoS.AtMostOnce).ShouldBeTrue($"step {step}");
                    model.Add(c);
                    break;
                case < 7:
                    router.Unsubscribe(connection, filter).ShouldBe(model.Remove(c), $"step {step}");
                    break;
                case < 8:
                    int held = 0;
                    foreach (HashSet<int> subscribers in plain.Concat(groups.Cast<HashSet<int>>()))
                    {
                        held += subscribers.Remove(c) ? 1 : 0;
                    }

                    router.Remove(connection).ShouldBe(held, $"step {step}");
                    break;
                default:
                    PublishAndCheck(router, encodedTopics[t], deliveries[t], connections, plain[t],
                        [.. Enumerable.Range(0, shareCount).Select(share => groups[t, share])], step);
                    break;
            }

            router.CountSubscribers(utf8Topics[t]).ShouldBe(plain[t].Count, $"step {step}");
            router.IsSubscribed(connection, utf8Topics[t]).ShouldBe(plain[t].Contains(c), $"step {step}");
            router.GroupCount.ShouldBe(groups.Cast<HashSet<int>>().Count(static members => members.Count > 0),
                $"step {step}");
        }

        int topicsHeld = Enumerable.Range(0, topicCount).Count(t => plain[t].Count > 0
            || Enumerable.Range(0, shareCount).Any(share => groups[t, share].Count > 0));
        router.TopicCount.ShouldBe(topicsHeld);
        foreach ((_, MqttWireConnection connection) in connections)
        {
            router.Remove(connection);
        }

        router.TopicCount.ShouldBe(0);
        router.GroupCount.ShouldBe(0);
        router.ConnectionCount.ShouldBe(0);
    }

    /// <summary>
    /// Publishes a message for <see cref="Changes_RandomOrderWithGroups_AgreeWithAModel"/> and checks what each
    /// connection was written against the model: every plain subscriber one copy, one member of each group one more,
    /// and nobody else anything.
    /// </summary>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="topic">
    /// The topic to publish to.
    /// </param>
    /// <param name="delivery">
    /// The packet one copy of the message is written as.
    /// </param>
    /// <param name="connections">
    /// Every connection.
    /// </param>
    /// <param name="plain">
    /// The model's plain subscribers of the topic.
    /// </param>
    /// <param name="groups">
    /// The model's groups of the topic, by share name; an empty one has no member.
    /// </param>
    /// <param name="step">
    /// The step, for the messages of a failure.
    /// </param>
    private static void PublishAndCheck(MqttTopicRouter router, MqttTopic topic, byte[] delivery,
        (TestConnection Link, MqttWireConnection Connection)[] connections, HashSet<int> plain,
        HashSet<int>[] groups, int step)
    {
        int groupCount = groups.Count(static members => members.Count > 0);
        router.Publish(topic, s_hi, MqttQoS.AtMostOnce).ShouldBe(plain.Count + groupCount, $"step {step}");
        int groupCopies = 0;
        for (int i = 0; i < connections.Length; i++)
        {
            byte[] written = connections[i].Link.TakeWritten();
            (written.Length % delivery.Length).ShouldBe(0, $"step {step}, connection {i}");
            int copies = written.Length / delivery.Length;
            int ofPlain = plain.Contains(i) ? 1 : 0;
            int memberships = groups.Count(members => members.Contains(i));
            copies.ShouldBeInRange(ofPlain, ofPlain + memberships, $"step {step}, connection {i}");
            groupCopies += copies - ofPlain;
        }

        groupCopies.ShouldBe(groupCount, $"step {step}");
        router.SharedMessagesDropped.ShouldBe(0, $"step {step}");
    }

    /// <summary>
    /// Creates a router with shared subscriptions on, round-robin.
    /// </summary>
    /// <returns>
    /// The router.
    /// </returns>
    private static MqttTopicRouter SharedRouter() => new(new MqttTopicRouterOptions { SharedSubscriptions = true });

    /// <summary>
    /// Opens connections and makes each a member of a group at QoS 0, in order.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="router">
    /// The router.
    /// </param>
    /// <param name="filter">
    /// The group's shared filter.
    /// </param>
    /// <param name="count">
    /// The number of members.
    /// </param>
    /// <param name="firstId">
    /// The number the first member's client id ends in; "m" and the number make the id.
    /// </param>
    /// <returns>
    /// The test's side of each member's connection, in the order they joined.
    /// </returns>
    private static TestConnection[] JoinGroup(ServerHarness harness, MqttTopicRouter router, string filter, int count,
        int firstId = 0)
    {
        TestConnection[] links = new TestConnection[count];
        for (int i = 0; i < count; i++)
        {
            (TestConnection link, MqttWireConnection connection) = Open(harness, $"m{firstId + i}");
            router.Subscribe(connection, filter, MqttQoS.AtMostOnce).ShouldBeTrue();
            links[i] = link;
        }

        return links;
    }

    /// <summary>
    /// Opens a connected connection.
    /// </summary>
    /// <param name="harness">
    /// The harness.
    /// </param>
    /// <param name="clientId">
    /// The client id.
    /// </param>
    /// <returns>
    /// The test's side of the connection, whose link shows what the server wrote, and the server's connection.
    /// </returns>
    private static (TestConnection Link, MqttWireConnection Connection) Open(ServerHarness harness, string clientId)
    {
        TestConnection connection = harness.Connect(clientId);
        return (connection, connection.Connection.ShouldNotBeNull());
    }

    /// <summary>
    /// Builds the message a client published to <see cref="Topic"/> with the payload "hi".
    /// </summary>
    /// <param name="qos">
    /// The QoS of the message.
    /// </param>
    /// <returns>
    /// The message, a view of static data.
    /// </returns>
    private static MqttPublish Publish(MqttQoS qos) => new("a/b"u8, s_hi, qos, retain: false);
}
