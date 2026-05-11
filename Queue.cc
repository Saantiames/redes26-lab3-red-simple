#ifndef QUEUE
#define QUEUE

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

class Queue : public cSimpleModule {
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

private:
    void sendNext();          // pop + send + reschedule endService
};

Define_Module(Queue);

// ──────────────────────────────────────────────────────────────
Queue::Queue() : endServiceEvent(nullptr), droppedPackets(0) {}

Queue::~Queue() {
    cancelAndDelete(endServiceEvent);
}

// ──────────────────────────────────────────────────────────────
void Queue::initialize() {
    buffer.setName("buffer");
    droppedPackets = 0;
    endServiceEvent = new cMessage("endService");

    buffersize = par("bufferSize");
    droppedPackets = 0;

    bufferSizeVector.setName("bufferSize");
    packetDropVector.setName("packetDrops");

}

// ──────────────────────────────────────────────────────────────
void Queue::finish() {
    recordScalar("Dropped packets", droppedPackets);
}

// ──────────────────────────────────────────────────────────────
//  Helper: send the front packet and schedule endService for when
//  the DatarateChannel finishes serialising it.
//  Only call this when the buffer is non-empty AND server is idle.
void Queue::sendNext() {
    cPacket *pkt = (cPacket *) buffer.pop();
    send(pkt, "out");

    // The channel now knows exactly when it will finish sending
    // the last bit of this packet.  We must not send again before
    // that moment — hence we schedule endService there.
    simtime_t txFinish =
        gate("out")->getTransmissionChannel()->getTransmissionFinishTime();
    scheduleAt(txFinish, endServiceEvent);
}

// ──────────────────────────────────────────────────────────────
void Queue::handleMessage(cMessage *msg) {

  if (buffer.getLength() >= bufferSize){
    droppedPackets++;
    packetDropsVector.redcord(droppedPackets);
    delete msg;
    return;
  }

    // if msg is signaling an endServiceEvent
    if (msg == endServiceEvent) {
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
            cChannel *ch = gate("out")->getTransmissionChannel();
            // If channel is still busy (edge case at t=0 or after a cancel),
            // wait for it; otherwise start now.
            simtime_t earliest = (ch && ch->isBusy())
                                 ? ch->getTransmissionFinishTime()
                                 : simTime();
            // Schedule a zero-delay (or minimal-delay) endService so that
            // sendNext() is called from handleMessage context, keeping the
            // flow uniform.
            scheduleAt(earliest, endServiceEvent);
        }
    }
}

#endif /* QUEUE */
