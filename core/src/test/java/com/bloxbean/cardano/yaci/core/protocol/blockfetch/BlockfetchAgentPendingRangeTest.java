package com.bloxbean.cardano.yaci.core.protocol.blockfetch;

import com.bloxbean.cardano.yaci.core.protocol.Segment;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.BatchDone;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.NoBlocks;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.RequestRange;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.messages.StartBatch;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Point;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A range asked for while another range is still being served must not be lost.
 * <p>
 * On one connection, ChainSync and BlockFetch are separate mini-protocols, and their messages may arrive in any order.
 * A ChainSync RollForward for block N+1 can arrive before the BlockFetch BatchDone that ends the request for block N.
 * Before this fix, BatchDone cleared the range for N+1, nothing was requested, and sync stopped (bloxbean/yaci#264).
 * These tests deliver the messages one after another with no delay, which is the worst case.
 */
class BlockfetchAgentPendingRangeTest {
    private static final Point BLOCK_N = new Point(100, "aa".repeat(32));
    private static final Point BLOCK_N1 = new Point(101, "bb".repeat(32));
    private static final Point BLOCK_N2 = new Point(102, "cc".repeat(32));

    private BlockfetchAgent agent;
    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() {
        agent = new BlockfetchAgent();
        channel = new EmbeddedChannel();
        agent.setChannel(channel);
    }

    @Test
    void rangeSetWhileStreaming_isSentAfterBatchDone() {
        requestRange(BLOCK_N, BLOCK_N);
        agent.receiveResponse(new StartBatch());

        // RollForward(N+1) handled before BatchDone(N)
        agent.resetPoints(BLOCK_N1, BLOCK_N1);
        agent.sendNextMessage(); // no agency: must send nothing yet
        assertThat(sentRanges()).isEmpty();

        agent.receiveResponse(new BatchDone());

        assertThat(sentRanges()).containsExactly(range(BLOCK_N1, BLOCK_N1));
        assertThat(agent.getCurrentState()).isEqualTo(BlockfetchState.Busy);
    }

    @Test
    void rangeSetWhileBusy_isSentAfterNoBlocks() {
        requestRange(BLOCK_N, BLOCK_N);

        agent.resetPoints(BLOCK_N1, BLOCK_N1);
        agent.receiveResponse(new NoBlocks());

        assertThat(sentRanges()).containsExactly(range(BLOCK_N1, BLOCK_N1));
    }

    @Test
    void latestRangeWins_whenSetTwiceWhileStreaming() {
        requestRange(BLOCK_N, BLOCK_N);
        agent.receiveResponse(new StartBatch());

        agent.resetPoints(BLOCK_N1, BLOCK_N1);
        agent.resetPoints(BLOCK_N1, BLOCK_N2);
        agent.receiveResponse(new BatchDone());

        assertThat(sentRanges()).containsExactly(range(BLOCK_N1, BLOCK_N2));
    }

    @Test
    void normalOrder_stillWorks_andSendsOnce() {
        requestRange(BLOCK_N, BLOCK_N);
        agent.receiveResponse(new StartBatch());
        agent.receiveResponse(new BatchDone());
        assertThat(sentRanges()).isEmpty();

        // RollForward(N+1) handled after BatchDone(N)
        requestRange(BLOCK_N1, BLOCK_N1);
        assertThat(agent.getCurrentState()).isEqualTo(BlockfetchState.Busy);
    }

    @Test
    void nothingPending_nothingSentAfterBatchDone() {
        requestRange(BLOCK_N, BLOCK_N);
        agent.receiveResponse(new StartBatch());
        agent.receiveResponse(new BatchDone());

        agent.sendNextMessage();

        assertThat(sentRanges()).isEmpty();
        assertThat(agent.getCurrentState()).isEqualTo(BlockfetchState.Idle);
    }

    @Test
    void listenerThatRequestsOnReadyForNextBatch_doesNotCauseDoubleSend() {
        agent.addListener(new BlockfetchAgentListener() {
            @Override
            public void readyForNextBatch() {
                agent.resetPoints(BLOCK_N2, BLOCK_N2);
                agent.sendNextMessage();
            }
        });
        requestRange(BLOCK_N, BLOCK_N);
        agent.receiveResponse(new StartBatch());
        agent.resetPoints(BLOCK_N1, BLOCK_N1);

        agent.receiveResponse(new BatchDone());

        assertThat(sentRanges()).hasSize(1);
        assertThat(agent.getCurrentState()).isEqualTo(BlockfetchState.Busy);
    }

    private void requestRange(Point from, Point to) {
        agent.resetPoints(from, to);
        agent.sendNextMessage();
        assertThat(sentRanges()).containsExactly(range(from, to));
    }

    private List<String> sentRanges() {
        List<String> ranges = new ArrayList<>();
        Object out;
        while ((out = channel.readOutbound()) != null) {
            ranges.add(hex(((Segment) out).getPayload()));
        }
        return ranges;
    }

    private static String range(Point from, Point to) {
        return hex(new RequestRange(from, to).serialize());
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) sb.append(String.format("%02x", b));
        return sb.toString();
    }
}
