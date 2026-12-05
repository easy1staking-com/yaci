package com.bloxbean.cardano.yaci.core.protocol.chainsync.n2n;

import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.FindIntersect;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.IntersectFound;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Point;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.RequestNext;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Tip;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * After a reconnect, the new connection has no intersection yet. The agent must send FindIntersect again.
 * Before this fix, reset() kept the old intersection, so the first message on the new connection was RequestNext,
 * and the node served the chain from its start (bloxbean/yaci#265).
 */
class ChainsyncAgentReconnectTest {
    private static final Point START = new Point(1000, "aa".repeat(32));
    private static final Tip TIP = new Tip(new Point(5000, "ff".repeat(32)), 4000);

    @Test
    void afterReset_firstMessageIsFindIntersect() {
        ChainsyncAgent agent = new ChainsyncAgent(new Point[]{START});
        assertThat(agent.buildNextMessage()).isInstanceOf(FindIntersect.class);

        agent.sendRequest(agent.buildNextMessage());
        agent.receiveResponse(new IntersectFound(START, TIP));
        assertThat(agent.buildNextMessage()).isInstanceOf(RequestNext.class);

        agent.reset(); // what the client does on reconnect

        assertThat(agent.buildNextMessage()).isInstanceOf(FindIntersect.class);
        assertThat(((FindIntersect) agent.buildNextMessage()).getPoints()).containsExactly(START);
    }
}
