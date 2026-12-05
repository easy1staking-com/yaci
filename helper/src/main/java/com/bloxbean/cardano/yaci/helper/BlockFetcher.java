package com.bloxbean.cardano.yaci.helper;

import com.bloxbean.cardano.yaci.core.common.GenesisConfig;
import com.bloxbean.cardano.yaci.core.config.YaciConfig;
import com.bloxbean.cardano.yaci.core.model.Block;
import com.bloxbean.cardano.yaci.core.model.Era;
import com.bloxbean.cardano.yaci.core.model.byron.ByronEbBlock;
import com.bloxbean.cardano.yaci.core.model.byron.ByronEbHead;
import com.bloxbean.cardano.yaci.core.model.byron.ByronMainBlock;
import com.bloxbean.cardano.yaci.core.model.byron.ByronBlockHead;
import com.bloxbean.cardano.yaci.core.model.BlockHeader;
import com.bloxbean.cardano.yaci.core.exception.BlockParseRuntimeException;
import com.bloxbean.cardano.yaci.core.protocol.State;
import com.bloxbean.cardano.yaci.core.network.TCPNodeClient;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.BlockfetchAgent;
import com.bloxbean.cardano.yaci.core.protocol.blockfetch.BlockfetchAgentListener;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Point;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Tip;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.n2n.ChainSyncAgentListener;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.n2n.ChainSyncState;
import com.bloxbean.cardano.yaci.core.protocol.chainsync.n2n.ChainsyncAgent;
import com.bloxbean.cardano.yaci.core.protocol.handshake.HandshakeAgent;
import com.bloxbean.cardano.yaci.core.protocol.handshake.HandshakeAgentListener;
import com.bloxbean.cardano.yaci.core.protocol.handshake.messages.VersionTable;
import com.bloxbean.cardano.yaci.core.protocol.handshake.util.N2NVersionTableConstant;
import com.bloxbean.cardano.yaci.core.protocol.keepalive.KeepAliveAgent;
import com.bloxbean.cardano.yaci.helper.api.Fetcher;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Use this fetcher to fetch blocks from Point-1 to Point-2 from a remote Cardano node using Node-to-node protocol.
 * There are two ways to receive blocks fetched by this fetcher
 * <p>
 * 1. through a consumer function passed to {@link #start(Consumer)},
 * <br>
 * 2. by attaching a {@link BlockfetchAgentListener} through {@link #addBlockFetchListener(BlockfetchAgentListener)}
 * </p>
 * <br>
 * <b>Note:</b> This fetcher can only return Shelley / Post-Shelley era blocks for now
 * <p></p>
 * <p>
 * Some nodes refuse a large range (Amaru serves at most 1000 blocks per request, Dingo max(5000, 3k)). In the default
 * "auto" mode, if the node answers NoBlocks to the whole range, the fetcher reads the headers with ChainSync and fetches
 * the range again in windows of at most {@link YaciConfig#getMaxBlocksPerRange()} blocks. Listeners still see one
 * batchStarted and one batchDone per {@link #fetch(Point, Point)}. See {@link YaciConfig#getBlockFetchRangeMode()}.
 * Header reading is sequential on this line (one round trip per block), so windowed mode suits a node on the same
 * host or LAN.
 * </p>
 * <p>
 * Example: Fetch block from point-1 to point-2 and receive blocks in a {@link Consumer} function
 * </p>
 *
 * <pre>
 * {@code
 * BlockFetcher blockFetcher = new BlockFetcher(node, nodePort, Constants.MAINNET_PROTOCOL_MAGIC);
 * blockFetcher.start(block -> {
 *    //process block
 * });
 *
 * Point from = new Point(70895877, "094de3242c9cc6504851c9ca1f109c379840364bb6a1a941353c87cf1f22cf06");
 * Point to = new Point(70896002, "1f58983e784ff3eabd9bdb97808402086baffbf51742a120d3635df867c16ad9");
 * blockFetcher.fetch(from, to);
 *
 * blockFetcher.shutdown();
 *  }
 * </pre>
 */
@Slf4j
public class BlockFetcher implements Fetcher<Block> {
    private String host;
    private int port;
    private VersionTable versionTable;
    private HandshakeAgent handshakeAgent;
    private KeepAliveAgent keepAliveAgent;
    private BlockfetchAgent blockfetchAgent;
    private ChainsyncAgent chainsyncAgent;
    private TCPNodeClient n2nClient;

    /** Listeners of the caller. LIFO, as on an Agent: the last one added runs first. */
    private final List<BlockfetchAgentListener> listeners = new ArrayList<>();
    private WindowedRangeFetch windowedFetch;
    /** The single RequestRange of an "auto" fetch, until the node starts a batch or refuses it. */
    private volatile boolean probeActive;
    private Point probeFrom;
    private Point probeTo;
    private boolean switchedFromProbe;
    /**
     * True once this instance fetched a whole refused range in windows (so the node limits range size): later fetches
     * skip the single RequestRange. Not set when the windowed fetch ended early, as after a genuine NoBlocks.
     */
    private volatile boolean windowedSticky;
    /** A FindIntersect to send when ChainSync next has agency. */
    private Point pendingIntersect;
    /** The last header read, confirmed to the ChainSync agent when the next one arrives. */
    private Point lastHeaderRead;

    private int lastKeepAliveResponseCookie = 0;
    private long lastKeepAliveResponseTime = 0;

    /**
     * Constructor to create BlockFetcher instance
     * @param host Cardano node host
     * @param port Cardano node port
     * @param protocolMagic Protocol Magic
     */
    public BlockFetcher(String host, int port, long protocolMagic) {
        this(host, port, N2NVersionTableConstant.v4AndAbove(protocolMagic));
    }

    /**
     * Constructor to create BlockFetcher instance
     * @param host Cardano node host
     * @param port Cardano node port
     * @param versionTable VersionTable for N2N protocol
     */
    public BlockFetcher(String host, int port, VersionTable versionTable) {
        this.host = host;
        this.port = port;
        this.versionTable = versionTable;
        init();
    }

    private void init() {
        handshakeAgent = new HandshakeAgent(versionTable);
        keepAliveAgent = new KeepAliveAgent();
        blockfetchAgent = new BlockfetchAgent();
        chainsyncAgent = new ChainsyncAgent(new Point[0]); // idle unless a range is fetched in windows
        n2nClient = new TCPNodeClient(host, port, handshakeAgent, keepAliveAgent, blockfetchAgent, chainsyncAgent);
        windowedFetch = new WindowedRangeFetch(new AgentPort(), new ListenerSink(),
                YaciConfig.INSTANCE.getMaxBlocksPerRange());

        handshakeAgent.addListener(new HandshakeAgentListener() {
            @Override
            public void handshakeOk() {
                if (windowedFetch.isActive()) {
                    // Requests in flight died with the old connection: resume after the last block delivered
                    blockfetchAgent.resetPoints(null, null);
                    pendingIntersect = null;
                    lastHeaderRead = null;
                    windowedFetch.onReconnected();
                } else {
                    blockfetchAgent.sendNextMessage();
                }
                keepAliveAgent.sendKeepAlive(1234);
            }
        });

        blockfetchAgent.addListener(new BlockfetchDispatcher());
        chainsyncAgent.addListener(new HeaderListener());

        keepAliveAgent.addListener(response -> {
            lastKeepAliveResponseCookie = response.getCookie();
            lastKeepAliveResponseTime = System.currentTimeMillis();
        });
    }

    /**
     * Invoke this method to establish the connection with remote Cardano node.
     * This method should be called only once.
     * @param receiver Consumer function to receive {@link Block}
     */
    public void start(Consumer<Block> receiver) {
        addListenerInternal(new BlockfetchAgentListener() {
            @Override
            public void blockFound(Block block) {
                if (receiver != null)
                    receiver.accept(block);
            }
        });

        if (!n2nClient.isRunning())
            n2nClient.start();
    }

    /**
     * Invoke this method to fetch blocks
     * This method should be called after {@link #start(Consumer)}
     * @param from Start point
     * @param to End point
     */
    public void fetch(Point from, Point to) {
        if (!isRunning())
            throw new IllegalStateException("fetch() should be called after start()");

        if (blockfetchAgent.isDone()) {
            log.warn("Agent status is Done. Can't reschedule new points.");
            return;
        }

        String mode = YaciConfig.INSTANCE.getBlockFetchRangeMode();
        if ("windowed".equalsIgnoreCase(mode) || (windowedSticky && !"single".equalsIgnoreCase(mode))) {
            probeActive = false;
            switchedFromProbe = false;
            blockfetchAgent.resetPoints(null, null);
            // Caller thread: hold the ChainSync monitor, as its callbacks do, while the fetch state is set up
            synchronized (chainsyncAgent) {
                windowedFetch.start(from, to, 0);
            }
            return;
        }

        probeActive = !"single".equalsIgnoreCase(mode);
        probeFrom = from;
        probeTo = to;
        blockfetchAgent.resetPoints(from, to);
        blockfetchAgent.sendNextMessage();
    }

    /**
     * Add a {@link BlockfetchAgentListener} to listen different block fetch events from {@link BlockfetchAgent}
     * @param listener
     */
    public void addBlockFetchListener(BlockfetchAgentListener listener) {
        if (this.isRunning())
            throw new IllegalStateException("Listener can be added only before start() call");

        if (listener != null)
            addListenerInternal(listener);
    }

    private synchronized void addListenerInternal(BlockfetchAgentListener listener) {
        listeners.add(0, listener);
    }

    private synchronized List<BlockfetchAgentListener> listeners() {
        return new ArrayList<>(listeners);
    }

    /**
     * Check if the agent connection is still alive
     * @return true if alive, false if not
     */
    @Override
    public boolean isRunning() {
        return n2nClient.isRunning();
    }

    /**
     * Invoke this method to close the socket connection to node
     */
    @Override
    public void shutdown() {
        windowedFetch.stop();
        probeActive = false;
        n2nClient.shutdown();
    }

    public void sendKeepAliveMessage(int cookie) {
        if (n2nClient.isRunning())
            keepAliveAgent.sendKeepAlive(cookie);
    }

    /**
     * Get the last keep alive response cookie
     * @return
     */
    public int getLastKeepAliveResponseCookie() {
        return lastKeepAliveResponseCookie;
    }

    /**
     * Get the last keep alive response time
     * @return
     */
    public long getLastKeepAliveResponseTime() {
        return lastKeepAliveResponseTime;
    }


    private static Point pointOf(BlockHeader header) {
        return new Point(header.getHeaderBody().getSlot(), header.getHeaderBody().getBlockHash());
    }

    private static Point pointOf(ByronBlockHead head) {
        long slot = GenesisConfig.getInstance().absoluteSlot(Era.Byron,
                head.getConsensusData().getSlotId().getEpoch(), head.getConsensusData().getSlotId().getSlot());
        return new Point(slot, head.getBlockHash());
    }

    private static Point pointOf(ByronEbHead head) {
        long slot = GenesisConfig.getInstance().absoluteSlot(Era.Byron, head.getConsensusData().getEpoch(), 0);
        return new Point(slot, head.getBlockHash());
    }

    /** The node refused the single RequestRange of an "auto" fetch: fetch the same range in windows. */
    private void switchToWindows() {
        probeActive = false;
        switchedFromProbe = true;
        log.warn("The node refused the range {} to {} (NoBlocks). Fetching it in windows of at most {} blocks",
                probeFrom, probeTo, YaciConfig.INSTANCE.getMaxBlocksPerRange());
        blockfetchAgent.resetPoints(null, null);
        windowedFetch.start(probeFrom, probeTo, 1);
    }

    /** Receives every BlockFetch event and decides what the caller's listeners see. */
    private class BlockfetchDispatcher implements BlockfetchAgentListener {
        @Override
        public void batchStarted() {
            if (windowedFetch.isActive()) {
                windowedFetch.onBatchStarted();
                return;
            }
            probeActive = false;
            listeners().forEach(BlockfetchAgentListener::batchStarted);
        }

        @Override
        public void batchDone() {
            if (windowedFetch.isActive())
                return; // the window's end is handled in readyForNextBatch
            listeners().forEach(BlockfetchAgentListener::batchDone);
        }

        @Override
        public void readyForNextBatch() {
            if (windowedFetch.isActive()) {
                windowedFetch.onBatchDone();
                return;
            }
            listeners().forEach(BlockfetchAgentListener::readyForNextBatch);
        }

        @Override
        public void blockFound(Block block) {
            listeners().forEach(l -> l.blockFound(block));
            if (windowedFetch.isActive())
                windowedFetch.onBlock(pointOf(block.getHeader()));
        }

        @Override
        public void byronBlockFound(ByronMainBlock byronBlock) {
            listeners().forEach(l -> l.byronBlockFound(byronBlock));
            if (windowedFetch.isActive())
                windowedFetch.onBlock(pointOf(byronBlock.getHeader()));
        }

        @Override
        public void byronEbBlockFound(ByronEbBlock byronEbBlock) {
            listeners().forEach(l -> l.byronEbBlockFound(byronEbBlock));
            if (windowedFetch.isActive())
                windowedFetch.onBlock(pointOf(byronEbBlock.getHeader()));
        }

        @Override
        public void noBlockFound(Point from, Point to) {
            if (windowedFetch.isActive()) {
                windowedFetch.onNoBlocks();
                return;
            }
            if (probeActive) {
                switchToWindows();
                return;
            }
            listeners().forEach(l -> l.noBlockFound(from, to));
        }

        @Override
        public void onParsingError(BlockParseRuntimeException e) {
            listeners().forEach(l -> l.onParsingError(e));
        }

        @Override
        public void onStateUpdate(State oldState, State newState) {
            listeners().forEach(l -> l.onStateUpdate(oldState, newState));
        }

        @Override
        public void onDisconnect() {
            listeners().forEach(BlockfetchAgentListener::onDisconnect);
        }
    }

    /** Feeds ChainSync headers to the windowed fetch. */
    private class HeaderListener implements ChainSyncAgentListener {
        @Override
        public void intersactFound(Tip tip, Point point) {
            lastHeaderRead = null;
            windowedFetch.onIntersectFound();
        }

        @Override
        public void intersactNotFound(Tip tip) {
            windowedFetch.onIntersectNotFound();
        }

        @Override
        public void rollforward(Tip tip, BlockHeader blockHeader) {
            onHeader(pointOf(blockHeader));
        }

        @Override
        public void rollforwardByronEra(Tip tip, ByronBlockHead byronBlockHead) {
            onHeader(pointOf(byronBlockHead));
        }

        @Override
        public void rollforwardByronEra(Tip tip, ByronEbHead byronEbHead) {
            onHeader(pointOf(byronEbHead));
        }

        private void onHeader(Point point) {
            lastHeaderRead = point;
            windowedFetch.onHeader(point);
        }

        @Override
        public void rollbackward(Tip tip, Point toPoint) {
            lastHeaderRead = null;
            windowedFetch.onRollback(toPoint);
        }

        /** Runs after the agent handled a message, inside its monitor (Agent.receiveResponse). */
        @Override
        public void onStateUpdate(State oldState, State newState) {
            // The agent sets its requested point after the listeners run: confirm the header now, so the agent's
            // current point equals the last header read. Then a RollBackward to that header is the plain "same
            // point" case and the agent keeps its intersection.
            if (lastHeaderRead != null) {
                chainsyncAgent.confirmBlock(lastHeaderRead);
                lastHeaderRead = null;
            }

            if (oldState == ChainSyncState.CanAwait && newState == ChainSyncState.MustReply)
                windowedFetch.onAwaitReply();

            if (chainsyncAgent.hasAgency() && pendingIntersect != null) {
                Point point = pendingIntersect;
                pendingIntersect = null;
                chainsyncAgent.reset(point);
                chainsyncAgent.sendNextMessage();
            }
        }
    }

    /** Sends the windowed fetch's requests through the agents. */
    private class AgentPort implements WindowedRangeFetch.Port {
        @Override
        public void findIntersect(Point point) {
            // Same monitor as Agent.receiveResponse, so the check and the hand-off to onStateUpdate cannot interleave
            synchronized (chainsyncAgent) {
                if (chainsyncAgent.hasAgency()) {
                    pendingIntersect = null;
                    chainsyncAgent.reset(point);
                    chainsyncAgent.sendNextMessage();
                } else {
                    // ChainSync waits for the node's answer (after AwaitReply, until the next block): send it then
                    log.info("ChainSync is waiting for the node; FindIntersect({}) will follow its answer", point);
                    pendingIntersect = point;
                }
            }
        }

        @Override
        public void requestNextHeader() {
            chainsyncAgent.sendNextMessage();
        }

        @Override
        public void requestRange(Point from, Point to) {
            blockfetchAgent.resetPoints(from, to);
            blockfetchAgent.sendNextMessage();
        }
    }

    /** What the caller's listeners see of a windowed fetch: one range. */
    private class ListenerSink implements WindowedRangeFetch.Sink {
        @Override
        public void batchStarted() {
            listeners().forEach(BlockfetchAgentListener::batchStarted);
        }

        @Override
        public void batchDone() {
            if (switchedFromProbe && windowedFetch.reachedTo())
                windowedSticky = true;
            listeners().forEach(BlockfetchAgentListener::batchDone);
            listeners().forEach(BlockfetchAgentListener::readyForNextBatch);
        }

        @Override
        public void noBlockFound(Point from, Point to) {
            blockfetchAgent.resetPoints(null, null);
            listeners().forEach(l -> l.noBlockFound(from, to));
        }
    }
}
