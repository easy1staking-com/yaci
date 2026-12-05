package com.bloxbean.cardano.yaci.helper;

import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Point;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives {@link WindowedRangeFetch} against a scripted node: a chain, a limit on blocks per range, and ChainSync and
 * BlockFetch answers interleaved in a random (seeded) order, because the two protocols give no order between them.
 */
class WindowedRangeFetchTest {

    // ---------------------------------------------------------------- scripted node

    /** A node with a chain of blocks at slots 10, 20, 30 ... and a limit on blocks per RequestRange. */
    static class FakeNode implements WindowedRangeFetch.Port, WindowedRangeFetch.Sink {
        final List<Point> chain = new ArrayList<>();
        final int limit;
        final Random random;
        final Deque<Runnable> chainSyncInbox = new ArrayDeque<>();
        final Deque<Runnable> blockFetchInbox = new ArrayDeque<>();

        WindowedRangeFetch fetch;
        int cursor = -1;              // index of the last header served
        boolean rollbackPending;      // first answer after an intersection
        boolean waitingAtTip;
        int maxQueued;

        final List<Point> delivered = new ArrayList<>();
        final List<String> requestedRanges = new ArrayList<>();
        final List<String> refusedRanges = new ArrayList<>();
        int batchStarted, batchDone, noBlockFound;
        Point noBlockFrom, noBlockTo;

        FakeNode(int length, int limit, long seed) {
            for (int i = 0; i < length; i++)
                chain.add(point(i));
            this.limit = limit;
            this.random = new Random(seed);
        }

        static Point point(int i) {
            return new Point(10L * (i + 1), String.format("%064x", i + 1));
        }

        int indexOf(Point p) {
            for (int i = 0; i < chain.size(); i++)
                if (chain.get(i).equals(p)) return i;
            return -1;
        }

        // Port
        @Override
        public void findIntersect(Point point) {
            chainSyncInbox.add(() -> {
                int i = indexOf(point);
                if (i < 0) {
                    fetch.onIntersectNotFound();
                } else {
                    cursor = i;
                    rollbackPending = true;
                    fetch.onIntersectFound();
                }
            });
        }

        @Override
        public void requestNextHeader() {
            chainSyncInbox.add(() -> {
                if (rollbackPending) {
                    rollbackPending = false;
                    fetch.onRollback(chain.get(cursor));
                } else if (cursor + 1 < chain.size()) {
                    cursor++;
                    fetch.onHeader(chain.get(cursor));
                } else {
                    waitingAtTip = true;
                    fetch.onAwaitReply();
                }
            });
        }

        @Override
        public void requestRange(Point from, Point to) {
            String range = from.getSlot() + "-" + to.getSlot();
            requestedRanges.add(range);
            int a = indexOf(from), b = indexOf(to);
            if (a < 0 || b < 0 || b < a || b - a + 1 > limit) {
                refusedRanges.add(range);
                blockFetchInbox.add(fetch::onNoBlocks);
                return;
            }
            blockFetchInbox.add(fetch::onBatchStarted);
            for (int i = a; i <= b; i++) {
                Point p = chain.get(i);
                blockFetchInbox.add(() -> {
                    delivered.add(p);
                    fetch.onBlock(p);
                });
            }
            blockFetchInbox.add(fetch::onBatchDone);
        }

        // Sink
        @Override
        public void batchStarted() {
            batchStarted++;
        }

        @Override
        public void batchDone() {
            batchDone++;
        }

        @Override
        public void noBlockFound(Point from, Point to) {
            noBlockFound++;
            noBlockFrom = from;
            noBlockTo = to;
        }

        /** Deliver queued answers, mixing the two protocols at random, until nothing is left. */
        void run() {
            int steps = 0;
            while (!chainSyncInbox.isEmpty() || !blockFetchInbox.isEmpty()) {
                boolean pickChainSync = blockFetchInbox.isEmpty()
                        || (!chainSyncInbox.isEmpty() && random.nextBoolean());
                (pickChainSync ? chainSyncInbox : blockFetchInbox).poll().run();
                maxQueued = Math.max(maxQueued, fetch.queuedHeaders());
                if (++steps > 10_000_000) throw new AssertionError("no progress");
            }
        }
    }

    private static FakeNode node(int length, int limit, int window, long seed) {
        FakeNode node = new FakeNode(length, limit, seed);
        node.fetch = new WindowedRangeFetch(node, node, window);
        return node;
    }

    private static void assertExactRange(FakeNode node, int fromIndex, int toIndex) {
        assertThat(node.delivered).containsExactlyElementsOf(node.chain.subList(fromIndex, toIndex + 1));
        assertThat(node.batchStarted).isEqualTo(1);
        assertThat(node.batchDone).isEqualTo(1);
        assertThat(node.noBlockFound).isZero();
        assertThat(node.fetch.isActive()).isFalse();
    }

    // ---------------------------------------------------------------- tests

    @TestFactory
    Stream<DynamicTest> deliversEveryBlockOnceInOrder() {
        List<DynamicTest> tests = new ArrayList<>();
        for (int w : new int[]{1, 2, 3, 500}) {
            for (int len : new int[]{w - 1, w, w + 1, 2 * w, 2 * w + 1, 5 * w + 3}) {
                if (len < 1) continue;
                for (long seed = 1; seed <= 3; seed++) {
                    final int window = w, blocks = len;
                    final long s = seed;
                    tests.add(DynamicTest.dynamicTest("window=" + w + " blocks=" + len + " seed=" + seed,
                            () -> deliversEveryBlockOnceInOrder(window, blocks, s)));
                }
            }
        }
        return tests.stream();
    }

    private void deliversEveryBlockOnceInOrder(int window, int blocks, long seed) {
        int length = blocks + 10; // the node has blocks after `to`
        FakeNode node = node(length, window, window, seed);

        node.fetch.start(node.chain.get(0), node.chain.get(blocks - 1), 0);
        node.run();

        assertExactRange(node, 0, blocks - 1);
        assertThat(node.refusedRanges).isEmpty();
        assertThat(node.maxQueued).isLessThanOrEqualTo(2 * window);
    }

    @Test
    void amaruLimit_1000_withDefaultWindow_neverRefused() {
        FakeNode node = node(3500, 1000, 500, 7);

        node.fetch.start(node.chain.get(20), node.chain.get(3400), 0);
        node.run();

        assertExactRange(node, 20, 3400);
        assertThat(node.refusedRanges).isEmpty();
        assertThat(node.requestedRanges).hasSize(7); // 3381 blocks / 500
    }

    @Test
    void fromEqualsTo_fetchesOneBlock() {
        FakeNode node = node(10, 1000, 500, 1);

        node.fetch.start(node.chain.get(4), node.chain.get(4), 0);
        node.run();

        assertExactRange(node, 4, 4);
    }

    @Test
    void toBeyondNodeTip_endsAtTip() {
        FakeNode node = node(50, 1000, 20, 1);
        Point unknownTo = new Point(10_000, "ff".repeat(32));

        node.fetch.start(node.chain.get(0), unknownTo, 0);
        node.run();

        assertExactRange(node, 0, 49);
        assertThat(node.waitingAtTip).isTrue();
    }

    @Test
    void toOrphaned_endsAtLastHeaderBeforeIt() {
        FakeNode node = node(50, 1000, 20, 1);
        Point orphan = new Point(305, "ee".repeat(32)); // between block 29 (slot 300) and block 30 (slot 310)

        node.fetch.start(node.chain.get(0), orphan, 0);
        node.run();

        assertExactRange(node, 0, 29);
    }

    @Test
    void fromNotOnChain_reportsNoBlockFound() {
        FakeNode node = node(50, 1000, 20, 1);
        Point unknownFrom = new Point(15, "dd".repeat(32));

        node.fetch.start(unknownFrom, node.chain.get(30), 0);
        node.run();

        assertThat(node.delivered).isEmpty();
        assertThat(node.noBlockFound).isEqualTo(1);
        assertThat(node.batchDone).isZero();
    }

    @Test
    void fromAfterTo_reportsNoBlockFoundWithoutRequests() {
        FakeNode node = node(50, 1000, 20, 1);

        node.fetch.start(node.chain.get(30), node.chain.get(10), 0);
        node.run();

        assertThat(node.noBlockFound).isEqualTo(1);
        assertThat(node.requestedRanges).isEmpty();
    }

    @Test
    void windowAboveNodeLimit_givesUpWithoutRepeatingTheRefusedRange() {
        FakeNode node = node(100, 10, 20, 1); // node serves at most 10, window asks for 20

        node.fetch.start(node.chain.get(0), node.chain.get(80), 0);
        node.run();

        assertThat(node.noBlockFound).isEqualTo(1);
        assertThat(node.batchDone).isZero();
        assertThat(node.refusedRanges).hasSize(1);
        Set<String> unique = new HashSet<>(node.refusedRanges);
        assertThat(unique).hasSameSizeAs(node.refusedRanges);
    }

    @Test
    void noBlocksBudget_countsTheRefusedSingleRange() {
        FakeNode node = node(100, 10, 20, 1);

        // Two NoBlocks already (the refused single RequestRange and one more): the first refusal here is the third
        node.fetch.start(node.chain.get(0), node.chain.get(80), 2);
        node.run();

        assertThat(node.noBlockFound).isEqualTo(1);
        assertThat(node.requestedRanges).hasSize(1);
    }

    @Test
    void reconnectMidRange_resumesAfterLastDeliveredBlock_withoutDuplicates() {
        FakeNode node = node(400, 1000, 50, 3);
        node.fetch.start(node.chain.get(0), node.chain.get(300), 0);

        // Run until some blocks arrived, then drop the connection: unanswered requests are lost
        while (node.delivered.size() < 120) {
            boolean cs = node.blockFetchInbox.isEmpty() || (!node.chainSyncInbox.isEmpty() && node.random.nextBoolean());
            (cs ? node.chainSyncInbox : node.blockFetchInbox).poll().run();
        }
        node.chainSyncInbox.clear();
        node.blockFetchInbox.clear();
        node.fetch.onReconnected();
        node.run();

        assertExactRange(node, 0, 300);
    }

    @Test
    void rollbackWhileReadingHeaders_endsTheRangeAtTheRollbackPoint() {
        FakeNode node = node(400, 1000, 50, 5);
        node.fetch.start(node.chain.get(0), node.chain.get(300), 0);

        // Read headers until the node has served block 120, then the node rolls back to block 100
        while (node.cursor < 120)
            node.chainSyncInbox.poll().run();
        node.chainSyncInbox.clear();
        node.fetch.onRollback(node.chain.get(100));
        node.run();

        assertThat(node.batchDone).isEqualTo(1);
        assertThat(node.noBlockFound).isZero();
        // Every block up to the rollback point, in order, once; nothing after it
        assertThat(node.delivered).containsExactlyElementsOf(node.chain.subList(0, 101));
    }

    @Test
    void headersStopWhileTwoWindowsAreQueued_backPressure() {
        FakeNode node = node(10_000, 1000, 100, 1);
        node.fetch.start(node.chain.get(0), node.chain.get(9_000), 0);

        // Serve only ChainSync: no window completes, so header reading must stop at 2 windows
        while (!node.chainSyncInbox.isEmpty())
            node.chainSyncInbox.poll().run();

        assertThat(node.fetch.queuedHeaders()).isLessThanOrEqualTo(200);
        assertThat(node.cursor).isLessThan(301);

        node.run();
        assertExactRange(node, 0, 9_000);
    }

    @Test
    void unrequestedIntersectFound_answersTheOutstandingRequest_andReadingContinues() {
        FakeNode node = node(60, 1000, 10, 1);
        node.fetch.start(node.chain.get(0), node.chain.get(40), 0);
        while (node.cursor < 5)
            node.chainSyncInbox.poll().run();
        node.chainSyncInbox.clear(); // the RequestNext was answered by IntersectFound instead
        node.fetch.onIntersectFound();
        node.run();

        assertExactRange(node, 0, 40);
    }
}
