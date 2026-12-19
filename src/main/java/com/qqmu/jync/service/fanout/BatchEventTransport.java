package com.qqmu.jync.service.fanout;

import java.util.List;

/**
 * Optional transport capability for publishing one transaction's events as a batch. The
 * fan-out capture and baseline publish hundreds of rows back to back; a transport that can
 * write/pipeline them together avoids per-row lock, syscall or network round trips while
 * preserving the exact event order.
 */
public interface BatchEventTransport extends EventTransport {

    void publishBatch(List<ChangeEvent> events) throws InterruptedException;
}
