// ─────────────────────────────────────────────────────────────
//  Simple modules
// ─────────────────────────────────────────────────────────────

simple Generator
{
    parameters:
        volatile double generationInterval @mutable @unit(s);
        int packetByteSize @unit(B);
        @display("i=block/source");
    gates:
        output out;
}

simple Queue
{
    parameters:
        int bufferSize;
        @display("i=block/queue;q=buffer");
    gates:
        input in;
        output out;
}

simple Sink
{
    parameters:
        @display("i=block/sink");
    gates:
        input in;
}

// ─────────────────────────────────────────────────────────────
//  Compound modules
// ─────────────────────────────────────────────────────────────

module NodeTx
{
    gates:
        output out;
    submodules:
        gen: Generator {
            @display("p=70,50");
        }
        txBuffer: Queue {
            @display("p=70,140");
        }
    connections:
        gen.out --> txBuffer.in;
        txBuffer.out --> out;
}

module NodeRx
{
    parameters:
        double rxToSinkDatarate @unit(bps) = default(1Mbps);
    gates:
        input in;
    submodules:
        rxBuffer: Queue {
            @display("p=70,50");
        }
        sink: Sink {
            @display("p=70,140");
        }
    connections:
        in --> rxBuffer.in;
        rxBuffer.out --> ned.DatarateChannel { datarate = parent.rxToSinkDatarate; } --> sink.in;
}

// ─────────────────────────────────────────────────────────────
//  Network
// ─────────────────────────────────────────────────────────────

network Network
{
    parameters:
        double txToQueueDatarate @unit(bps) = default(1Mbps);
        double queueToRxDatarate @unit(bps) = default(1Mbps);
        double linkDelay @unit(s) = default(100us);
    submodules:
        nodeTx: NodeTx;
        queue:  Queue;
        nodeRx: NodeRx;
    connections:
        nodeTx.out --> ned.DatarateChannel { datarate = parent.txToQueueDatarate; delay = parent.linkDelay; } --> queue.in;
        queue.out  --> ned.DatarateChannel { datarate = parent.queueToRxDatarate; delay = parent.linkDelay; } --> nodeRx.in;
}
