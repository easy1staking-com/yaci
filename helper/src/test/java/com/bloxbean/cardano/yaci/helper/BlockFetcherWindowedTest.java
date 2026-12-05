package com.bloxbean.cardano.yaci.helper;

import com.bloxbean.cardano.yaci.core.config.YaciConfig;
import com.bloxbean.cardano.yaci.core.model.BlockHeader;
import com.bloxbean.cardano.yaci.core.model.HeaderBody;
import com.bloxbean.cardano.yaci.core.protocol.Segment;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.BlockfetchAgent;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.BlockfetchAgentListener;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.BatchDone;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.NoBlocks;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.RequestRange;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.StartBatch;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.FindIntersect;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.IntersectFound;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Point;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.RequestNext;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.RollForward;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Rollbackward;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Tip;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.n2n.ChainsyncAgent;
import com.bloxbean.cardano.yaci.core.protocol.handshake.HandshakeAgent;
import com.bloxbean.cardano.yaci.core.protocol.handshake.HandshakeAgentListener;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * BlockFetcher with the real ChainSync and BlockFetch agents on an EmbeddedChannel, no network: checks the requests
 * it writes and the events its listeners see.
 */
class BlockFetcherWindowedTest {
    private static final Tip TIP = new Tip(new Point(100_000, "ff".repeat(32)), 10_000);

    private BlockFetcher fetcher;
    private BlockfetchAgent blockfetchAgent;
    private ChainsyncAgent chainsyncAgent;
    private HandshakeAgent handshakeAgent;
    private EmbeddedChannel channel;
    private final List<String> events = new ArrayList<>();
    private boolean running;
    private String savedMode;
    private int savedWindow;

    @BeforeEach
    void setUp() throws Exception {
        savedMode = YaciConfig.INSTANCE.getBlockFetchRangeMode();
        savedWindow = YaciConfig.INSTANCE.getMaxBlocksPerRange();
        YaciConfig.INSTANCE.setMaxBlocksPerRange(2);
    }

    @AfterEach
    void tearDown() {
        YaciConfig.INSTANCE.setBlockFetchRangeMode(savedMode);
        YaciConfig.INSTANCE.setMaxBlocksPerRange(savedWindow);
    }

    private void newFetcher(String mode) throws Exception {
        YaciConfig.INSTANCE.setBlockFetchRangeMode(mode);
        fetcher = new BlockFetcher("localhost", 1, 1) {
            @Override
            public boolean isRunning() {
                return running;
            }
        };
        blockfetchAgent = field("blockfetchAgent");
        chainsyncAgent = field("chainsyncAgent");
        handshakeAgent = field("handshakeAgent");
        channel = new EmbeddedChannel();
        blockfetchAgent.setChannel(channel);
        chainsyncAgent.setChannel(channel);
        ((com.bloxbean.cardano.yaci.core.protocol.Agent<?>) field("keepAliveAgent")).setChannel(channel);

        fetcher.addBlockFetchListener(new BlockfetchAgentListener() {
            @Override
            public void batchStarted() {
                events.add("batchStarted");
            }

            @Override
            public void batchDone() {
                events.add("batchDone");
            }

            @Override
            public void noBlockFound(Point from, Point to) {
                events.add("noBlockFound " + from.getSlot() + "-" + to.getSlot());
            }
        });
        running = true;
    }

    @SuppressWarnings("unchecked")
    private <T> T field(String name) throws Exception {
        Field f = BlockFetcher.class.getDeclaredField(name);
        f.setAccessible(true);
        return (T) f.get(fetcher);
    }

    private static Point p(int i) {
        return new Point(10L * i, String.format("%064x", i));
    }

    private static RollForward header(int i) {
        BlockHeader header = BlockHeader.builder()
                .headerBody(HeaderBody.builder().slot(10L * i).blockHash(String.format("%064x", i)).build())
                .build();
        return new RollForward(null, null, header, TIP);
    }

    private List<String> sent() {
        List<String> out = new ArrayList<>();
        Object o;
        while ((o = channel.readOutbound()) != null) {
            Segment s = (Segment) o;
            out.add(s.getProtocol() + ":" + hex(s.getPayload()));
        }
        return out;
    }

    private static String range(Point a, Point b) {
        return "3:" + hex(new RequestRange(a, b).serialize());
    }

    private static String findIntersect(Point a) {
        return "2:" + hex(new FindIntersect(new Point[]{a}).serialize());
    }

    private static String requestNext() {
        return "2:" + hex(new RequestNext().serialize());
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) sb.append(String.format("%02x", b));
        return sb.toString();
    }

    @Test
    void auto_refusedRange_isFetchedInWindows_andListenersSeeOneRange() throws Exception {
        newFetcher("auto");

        fetcher.fetch(p(1), p(3));
        assertThat(sent()).containsExactly(range(p(1), p(3)));

        blockfetchAgent.receiveResponse(new NoBlocks());
        assertThat(sent()).containsExactly(findIntersect(p(1)));
        assertThat(events).isEmpty(); // the refusal is handled, not reported

        chainsyncAgent.receiveResponse(new IntersectFound(p(1), TIP));
        assertThat(sent()).containsExactly(requestNext());
        chainsyncAgent.receiveResponse(new Rollbackward(p(1), TIP));
        assertThat(sent()).containsExactly(requestNext());

        chainsyncAgent.receiveResponse(header(2)); // window is full: [1, 2]
        assertThat(sent()).containsExactly(range(p(1), p(2)), requestNext());

        chainsyncAgent.receiveResponse(header(3)); // `to`: headers done
        assertThat(sent()).isEmpty();

        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());
        assertThat(sent()).containsExactly(range(p(3), p(3)));
        assertThat(events).containsExactly("batchStarted");

        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());
        assertThat(events).containsExactly("batchStarted", "batchDone");
        assertThat(sent()).isEmpty();
    }

    @Test
    void auto_rangeServed_behavesAsBefore() throws Exception {
        newFetcher("auto");

        fetcher.fetch(p(1), p(3));
        assertThat(sent()).containsExactly(range(p(1), p(3)));
        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());

        assertThat(events).containsExactly("batchStarted", "batchDone");
        assertThat(sent()).isEmpty(); // ChainSync never used
    }

    @Test
    void single_refusedRange_isReported() throws Exception {
        newFetcher("single");

        fetcher.fetch(p(1), p(3));
        blockfetchAgent.receiveResponse(new NoBlocks());

        assertThat(events).containsExactly("noBlockFound 10-30");
        sent();
    }

    @Test
    void reconnectDuringWindowedFetch_doesNotResendTheRefusedRange() throws Exception {
        newFetcher("auto");
        fetcher.fetch(p(1), p(3));
        blockfetchAgent.receiveResponse(new NoBlocks());
        chainsyncAgent.receiveResponse(new IntersectFound(p(1), TIP));
        sent();

        // Reconnect: the client resets every agent, then the handshake completes again
        blockfetchAgent.reset();
        chainsyncAgent.reset();
        handshakeOk();

        List<String> out = sent();
        assertThat(out).doesNotContain(range(p(1), p(3)));
        assertThat(out).contains(findIntersect(p(1)));
    }

    @Test
    void reconnectAfterRefusal_inSingleMode_resendsAsBefore() throws Exception {
        newFetcher("single");
        fetcher.fetch(p(1), p(3));
        sent();
        blockfetchAgent.reset();
        handshakeOk();
        assertThat(sent()).contains(range(p(1), p(3)));
    }

    /** Reach windowed mode on headers p(1)..: probe refused, intersection found, echo rollback answered. */
    private void intoWindowedMode(Point from, Point to) throws Exception {
        fetcher.fetch(from, to);
        blockfetchAgent.receiveResponse(new NoBlocks());
        chainsyncAgent.receiveResponse(new IntersectFound(from, TIP));
        chainsyncAgent.receiveResponse(new Rollbackward(from, TIP));
        sent();
    }

    @Test
    void rollbackToTheLastHeaderRead_continuesWithRequestNext_andCompletes() throws Exception {
        YaciConfig.INSTANCE.setMaxBlocksPerRange(10);
        newFetcher("auto");
        intoWindowedMode(p(1), p(6));

        chainsyncAgent.receiveResponse(header(2));
        chainsyncAgent.receiveResponse(header(3));
        chainsyncAgent.receiveResponse(header(4));
        sent();

        chainsyncAgent.receiveResponse(new Rollbackward(p(4), TIP)); // node rolls back to the client's own point
        assertThat(sent()).containsExactly(requestNext());

        chainsyncAgent.receiveResponse(header(5));
        chainsyncAgent.receiveResponse(header(6)); // `to`
        assertThat(sent()).containsExactly(requestNext(), range(p(1), p(6)));

        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());
        assertThat(events).containsExactly("batchStarted", "batchDone");
    }

    @Test
    void chainSyncWaitingAtTip_nextFetchSendsFindIntersectWhenTheNodeAnswers() throws Exception {
        YaciConfig.INSTANCE.setMaxBlocksPerRange(10);
        newFetcher("windowed");
        fetcher.fetch(p(1), new Point(10_000, "ee".repeat(32))); // `to` beyond the tip
        chainsyncAgent.receiveResponse(new IntersectFound(p(1), TIP));
        chainsyncAgent.receiveResponse(new Rollbackward(p(1), TIP));
        chainsyncAgent.receiveResponse(header(2));
        chainsyncAgent.receiveResponse(new com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.AwaitReply());
        assertThat(sent()).contains(range(p(1), p(2)));
        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());
        assertThat(events).containsExactly("batchStarted", "batchDone");

        // ChainSync is in MustReply: a new fetch must wait, then intersect as soon as the node answers
        events.clear();
        fetcher.fetch(p(2), p(3));
        assertThat(sent()).isEmpty();
        chainsyncAgent.receiveResponse(header(3)); // the node's next block ends the wait
        assertThat(sent()).containsExactly(findIntersect(p(2)));
    }

    @Test
    void genuineNoBlocks_thatEndsEarly_doesNotMakeWindowedModeSticky() throws Exception {
        YaciConfig.INSTANCE.setMaxBlocksPerRange(10);
        newFetcher("auto");
        Point orphan = new Point(25, "ee".repeat(32)); // between p(2) and p(3): not on the node's chain
        intoWindowedMode(p(1), orphan);
        chainsyncAgent.receiveResponse(header(2));
        chainsyncAgent.receiveResponse(header(3)); // past `to`: range ends at p(2)
        assertThat(sent()).contains(range(p(1), p(2)));
        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());
        assertThat(events).containsExactly("batchStarted", "batchDone");

        fetcher.fetch(p(3), p(5));
        assertThat(sent()).containsExactly(range(p(3), p(5))); // single RequestRange again, not ChainSync
    }

    @Test
    void wholeRefusedRangeFetchedInWindows_makesWindowedModeSticky() throws Exception {
        newFetcher("auto");
        intoWindowedMode(p(1), p(2));
        chainsyncAgent.receiveResponse(header(2));
        sent();
        blockfetchAgent.receiveResponse(new StartBatch());
        blockfetchAgent.receiveResponse(new BatchDone());

        fetcher.fetch(p(2), p(4));
        assertThat(sent()).doesNotContain(range(p(2), p(4)));
    }

    private void handshakeOk() throws Exception {
        Field f = com.bloxbean.cardano.yaci.core.protocol.Agent.class.getDeclaredField("agentListeners");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<Object> ls = (List<Object>) f.get(handshakeAgent);
        for (Object l : ls)
            if (l instanceof HandshakeAgentListener)
                ((HandshakeAgentListener) l).handshakeOk();
    }
}
