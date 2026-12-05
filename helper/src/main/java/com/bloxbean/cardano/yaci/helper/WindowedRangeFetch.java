package com.bloxbean.cardano.yaci.helper;

import com.bloxbean.cardano.yaci.core.protocol.chainsync.messages.Point;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.Objects;

/**
 * Fetches the blocks from {@code from} to {@code to} (both included) in windows of at most {@code windowSize} blocks.
 * <p>
 * Some nodes refuse a BlockFetch RequestRange above a size limit (Amaru: 1000 blocks, Dingo: max(5000, 3k)). A range
 * needs the exact point of its last block, so this class first reads block headers with ChainSync, then asks for each
 * window with one RequestRange. Blocks stream to the caller as they arrive; only header points are kept, at most
 * {@code 2 * windowSize} of them.
 * <p>
 * The class holds the decisions only. The caller wires it to the ChainSync and BlockFetch agents through {@link Port}
 * and receives the range-level events through {@link Sink}: one batchStarted, then one batchDone after the last
 * window, or one noBlockFound if the range cannot be fetched. A range can end early with batchDone, after a WARN log:
 * when {@code to} is not on the node's chain or is beyond its tip, or when a rollback happens while headers are read.
 * {@link #reachedTo()} tells which.
 * <p>
 * All methods are called on the connection's event loop, except {@link #start} which the caller invokes while no
 * request of this fetch is in flight.
 */
@Slf4j
class WindowedRangeFetch {
    /** NoBlocks answers in a row after which the fetch gives up. Dingo closes the connection after 5. */
    static final int MAX_CONSECUTIVE_NO_BLOCKS = 3;

    interface Port {
        /** Find the intersection at this point with ChainSync, as soon as ChainSync has agency. */
        void findIntersect(Point point);

        /** Send ChainSync RequestNext. */
        void requestNextHeader();

        /** Send BlockFetch RequestRange(from, to). */
        void requestRange(Point from, Point to);
    }

    interface Sink {
        void batchStarted();

        void batchDone();

        void noBlockFound(Point from, Point to);
    }

    private final Port port;
    private final Sink sink;
    private final int windowSize;

    private boolean active;
    private Point from;
    private Point to;

    /** Header points read but not yet requested, in chain order. */
    private final ArrayDeque<Point> headers = new ArrayDeque<>();
    /** The last header point appended, or the point ChainSync intersected at. */
    private Point lastHeader;
    private boolean headersDone;
    private boolean reachedTo;
    private boolean headerRequested;
    private boolean intersecting;

    private Point windowFirst;
    private Point windowLast;
    private Point refusedFirst;
    private Point refusedLast;

    private Point lastDelivered;
    private boolean started;
    private int consecutiveNoBlocks;

    WindowedRangeFetch(Port port, Sink sink, int windowSize) {
        if (windowSize < 1)
            throw new IllegalArgumentException("windowSize must be at least 1");
        this.port = Objects.requireNonNull(port);
        this.sink = Objects.requireNonNull(sink);
        this.windowSize = windowSize;
    }

    boolean isActive() {
        return active;
    }

    /**
     * True if the last fetch read the header of {@code to}. False if it ended early: {@code to} was rolled back or
     * beyond the node's tip, or a rollback cut the range. The caller then got batchDone after fewer blocks.
     */
    boolean reachedTo() {
        return reachedTo;
    }

    /** Header points held in memory (for tests). */
    int queuedHeaders() {
        return headers.size();
    }

    /**
     * Start fetching the range.
     *
     * @param noBlocksSoFar NoBlocks answers this range already got (for example a refused single RequestRange)
     */
    void start(Point from, Point to, int noBlocksSoFar) {
        if (from.getSlot() > to.getSlot()) {
            sink.noBlockFound(from, to);
            return;
        }

        this.active = true;
        this.from = from;
        this.to = to;
        this.lastDelivered = null;
        this.started = false;
        this.consecutiveNoBlocks = noBlocksSoFar;
        this.refusedFirst = null;
        this.refusedLast = null;
        this.reachedTo = false;
        resume();
    }

    /** The connection was lost and opened again: read headers again from the last block delivered. */
    void onReconnected() {
        if (!active)
            return;
        log.info("Windowed range fetch: reconnected, resuming after {}", lastDelivered != null ? lastDelivered : from);
        resume();
    }

    /** Stop without any further event. */
    void stop() {
        active = false;
    }

    void onIntersectFound() {
        if (!active)
            return;
        // Also when not asked for: the ChainSync agent re-intersects by itself after some rollbacks. Either way the
        // outstanding request is answered and header reading continues.
        intersecting = false;
        headerRequested = false;
        requestMoreHeaders();
    }

    void onIntersectNotFound() {
        if (!active)
            return;
        intersecting = false;
        headerRequested = false;
        if (lastDelivered == null) {
            log.warn("Windowed range fetch: the node does not have {}", from);
            fail(from, to);
        } else {
            log.warn("Windowed range fetch: the node no longer has {}; ending the range early", lastDelivered);
            headersDone = true;
            headers.clear();
            dispatch();
        }
    }

    void onHeader(Point point) {
        if (!active || intersecting)
            return;
        headerRequested = false;
        if (headersDone)
            return;

        if (point.getSlot() > to.getSlot()) {
            headersDone = true; // `to` is not on this chain any more: end with the last header before it
        } else {
            headers.add(point);
            lastHeader = point;
            if (Objects.equals(point.getHash(), to.getHash())) {
                headersDone = true;
                reachedTo = true;
            }
        }

        dispatch();
        requestMoreHeaders();
    }

    void onRollback(Point point) {
        if (!active || intersecting)
            return;
        headerRequested = false;
        if (headersDone)
            return;

        if (samePoint(point, lastHeader)) { // the first answer after an intersection rolls back to it
            requestMoreHeaders();
            return;
        }

        log.warn("Windowed range fetch: rollback to {} while reading headers; ending the range there", point);
        truncateAfter(point);
        headersDone = true;
        dispatch();
    }

    /** ChainSync is at the node's tip and waits for a new block: no more headers for now. */
    void onAwaitReply() {
        if (!active || intersecting || headersDone)
            return;
        log.info("Windowed range fetch: reached the node's tip before {}", to);
        headersDone = true;
        dispatch();
    }

    void onBatchStarted() {
        if (!active)
            return;
        if (!started) {
            started = true;
            sink.batchStarted();
        }
    }

    void onBlock(Point point) {
        if (!active)
            return;
        lastDelivered = point;
        consecutiveNoBlocks = 0;
    }

    void onBatchDone() {
        if (!active)
            return;
        windowFirst = null;
        windowLast = null;
        refusedFirst = null;
        refusedLast = null;
        dispatch();
        requestMoreHeaders();
    }

    void onNoBlocks() {
        if (!active)
            return;
        Point first = windowFirst;
        Point last = windowLast;
        windowFirst = null;
        windowLast = null;
        consecutiveNoBlocks++;

        if (consecutiveNoBlocks >= MAX_CONSECUTIVE_NO_BLOCKS || refusedFirst != null) {
            log.warn("Windowed range fetch: the node refused {} to {}; giving up", first, last);
            fail(first, last);
            return;
        }

        // The window's headers may be from a fork the node dropped: read them again once
        log.warn("Windowed range fetch: the node refused {} to {}; reading headers again", first, last);
        refusedFirst = first;
        refusedLast = last;
        resume();
    }

    private void resume() {
        headers.clear();
        windowFirst = null;
        windowLast = null;
        headersDone = false;
        headerRequested = false;

        Point anchor = lastDelivered != null ? lastDelivered : from;
        if (lastDelivered == null)
            headers.add(from); // `from` is part of the range
        lastHeader = anchor;
        intersecting = true;
        port.findIntersect(anchor);
    }

    private void requestMoreHeaders() {
        if (!active || headersDone || headerRequested || intersecting)
            return;
        if (headers.size() >= 2 * windowSize)
            return; // back-pressure: wait until a window is requested
        headerRequested = true;
        port.requestNextHeader();
    }

    private void dispatch() {
        if (!active || windowFirst != null)
            return;

        if (headers.isEmpty()) {
            if (headersDone)
                finish();
            return;
        }

        if (headers.size() < windowSize && !headersDone)
            return;

        Point first = headers.poll();
        Point last = first;
        for (int n = 1; n < windowSize && !headers.isEmpty(); n++)
            last = headers.poll();

        if (refusedFirst != null && samePoint(first, refusedFirst) && samePoint(last, refusedLast)) {
            log.warn("Windowed range fetch: headers are unchanged and the node refused {} to {}; giving up", first, last);
            fail(first, last);
            return;
        }

        windowFirst = first;
        windowLast = last;
        port.requestRange(first, last);
    }

    private void truncateAfter(Point point) {
        boolean found = false;
        for (Iterator<Point> it = headers.iterator(); it.hasNext(); ) {
            Point p = it.next();
            if (found)
                it.remove();
            else if (samePoint(p, point))
                found = true;
        }
        if (!found)
            headers.clear(); // the rollback point is before every header still queued
    }

    private void finish() {
        active = false;
        if (!started)
            sink.batchStarted();
        sink.batchDone();
    }

    private void fail(Point first, Point last) {
        active = false;
        sink.noBlockFound(first, last);
    }

    private static boolean samePoint(Point a, Point b) {
        if (a == null || b == null)
            return false;
        return a.getSlot() == b.getSlot() && Objects.equals(a.getHash(), b.getHash());
    }
}
