#ifndef QUEUE
#define QUEUE

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

class Queue: public cSimpleModule {
private:
    cQueue buffer;
    cMessage *endServiceEvent;
    int buffersize;
    long droppedPackets;
    cOutVector bufferSizeVector;
    cOutVector pocketDropVector;
    simtime_t serviceTime;
public:
    Queue();
    virtual ~Queue();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
};

Define_Module(Queue);

Queue::Queue() {
    endServiceEvent = NULL;
}

Queue::~Queue() {
    cancelAndDelete(endServiceEvent);
}

void Queue::initialize() {
    buffer.setName("buffer");
    endServiceEvent = new cMessage("endService");

    buffersize = par("bufferSize");
    droppedPackets = 0;

    bufferSizeVector.setName("bufferSize");
    packetDropVector.setName("packetDrops");

}

void Queue::finish() {
    recordScalar("Dropped packets", droppedPackets);
}

void Queue::handleMessage(cMessage *msg) {

  if (buffer.getLength() >= bufferSize){
    droppedPackets++;
    packetDropsVector.redcord(droppedPackets);
    delete msg;
    return;
  }

    // if msg is signaling an endServiceEvent
    if (msg == endServiceEvent) {
        // if packet in buffer, send next one
        if (!buffer.isEmpty()) {
            // dequeue packet
            cMessage *pkt = (cMessage*) buffer.pop();
            
            cChannel *channel = gate("out")->findTransmissionChannel();
            simtime_t serviceTime = channel ? channel->calculateDuration(pkt) : SIMTIME_ZERO;
            // send packet
            send(pkt, "out");
            bufferSizeVector.redcord(buffer.getLength());

            // start new service
            serviceTime = par("serviceTime");
            scheduleAt(simTime() + serviceTime, endServiceEvent);
        }
        return;
    } else { // if msg is a data packet
        // enqueue the packet
        buffer.insert(msg);
        bufferSizeVector.record(buffer.getLength());
        // if the server is idle
        if (!endServiceEvent->isScheduled()) {
            // start the service
            scheduleAt(simTime(), endServiceEvent);
        }
    }
}

#endif /* QUEUE */
