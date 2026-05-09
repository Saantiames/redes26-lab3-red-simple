simple Generator
{
    parameters:
        volatile double generationInterval @mutable; // segundos
		int packetByteSize; // bytes
        @display("i=block/source");
    gates:
        output out;
}

simple Queue
{
    parameters:
        volatile double serviceTime; // sec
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

network Network
{
    @display("bgl=2");
    submodules:
        gen: Generator {
            @display("p=30,30");
        }
        queue: Queue {
            @display("p=130,30");
        }
        sink: Sink {
            @display("p=230,30");
        }
    connections:
        gen.out --> queue.in;
        queue.out --> sink.in;
}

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
        rxBuffer.out --> { datarate = parent.rxToSinkDatarate; } --> sink.in;
}
