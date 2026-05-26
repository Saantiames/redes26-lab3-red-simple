// -------------------------------------------------------------
//  Módulos simples
// -------------------------------------------------------------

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
        input  in;
        output out;
}

simple Sink
{
    parameters:
        @display("i=block/sink");
    gates:
        input in;
}

simple TransportTx
{
    parameters:
        int bufferSize;
        double ssthresh = default(1000);
        @display("i=block/queue;q=buffer");
    gates:
        input  fromApp;       // paquetes desde el generador
        inout  toNet;         // data out ($o) / feedback in ($i)
}

simple TransportRx
{
    parameters:
        int bufferSize;
        @display("i=block/queue;q=buffer");
    gates:
        output toApp;         // paquetes hacia el sink
        inout  toNet;         // data in ($i) / feedback out ($o)
}

// -------------------------------------------------------------
//  Módulos compuestos
// -------------------------------------------------------------

module NodeTx
{
    gates:
        inout out;            // bidireccional: data out / feedback in
    submodules:
        gen:       Generator   { @display("p=70,50");  }
        transport: TransportTx { @display("p=70,140"); }
    connections:
        gen.out           --> transport.fromApp;
        transport.toNet   <--> out;
}

module NodeRx
{
    parameters:
        double rxToSinkDatarate @unit(bps) = default(1Mbps);
    gates:
        inout in;             // bidireccional: data in / feedback out
    submodules:
        transport: TransportRx { @display("p=70,50");  }
        sink:      Sink        { @display("p=70,140"); }
    connections:
        in                <--> transport.toNet;
        transport.toApp   --> ned.DatarateChannel { datarate = parent.rxToSinkDatarate; } --> sink.in;
}

// -------------------------------------------------------------
//  Network
// -------------------------------------------------------------

network Network
{
    parameters:
        double txToQueueDatarate    @unit(bps) = default(1Mbps);
        double queueToRxDatarate    @unit(bps) = default(1Mbps);
        double feedbackDatarate     @unit(bps) = default(1Mbps);
        double linkDelay            @unit(s)   = default(100us);

    submodules:
        nodeTx:        NodeTx { @display("p=80,150");  }
        queue:         Queue  { @display("p=250,150"); }
        feedbackQueue: Queue  { @display("p=250,260"); }
        nodeRx:        NodeRx { @display("p=420,150"); }

    connections:
        // -- Ruta de avance (forward) (data) ------------------------------
        nodeTx.out$o --> ned.DatarateChannel { datarate = parent.txToQueueDatarate; delay = parent.linkDelay; } --> queue.in;
        queue.out    --> ned.DatarateChannel { datarate = parent.queueToRxDatarate; delay = parent.linkDelay; } --> nodeRx.in$i;

        // -- Ruta de retorno (feedback) ---------------------------
        nodeRx.in$o       --> ned.DatarateChannel { datarate = parent.feedbackDatarate; delay = parent.linkDelay; } --> feedbackQueue.in;
        feedbackQueue.out --> ned.DatarateChannel { datarate = parent.feedbackDatarate; delay = parent.linkDelay; } --> nodeTx.out$i;
}
