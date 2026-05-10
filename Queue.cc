#ifndef QUEUE
#define QUEUE

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

class Queue : public cSimpleModule {
private:
    cPacketQueue buffer;
    cMessage     *endServiceEvent;
    long          droppedPackets;

    // Statistics
    cOutVector    bufferSizeVector;
    cOutVector    packetDropVector;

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

    bufferSizeVector.setName("bufferSize");
    packetDropVector.setName("packetDrop");
}

// ──────────────────────────────────────────────────────────────
void Queue::finish() {
    recordScalar("droppedPackets", droppedPackets);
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

    // ── endService fires: channel just freed ───────────────────
    if (msg == endServiceEvent) {
        if (!buffer.isEmpty()) {
            sendNext();           // send next; reschedule for its finish
        }
        // else: server goes idle — next arrival will restart it
        bufferSizeVector.record(buffer.getLength());
        return;
    }

    // ── Incoming packet ────────────────────────────────────────
    cPacket *pkt = check_and_cast<cPacket *>(msg);
    int maxSize   = par("bufferSize");

    if (buffer.getLength() >= maxSize) {
        // Buffer full → drop packet
        droppedPackets++;
        packetDropVector.record(1);
        delete pkt;
    } else {
        buffer.insert(pkt);
        bufferSizeVector.record(buffer.getLength());

        // If server is idle, start serving immediately.
        // Guard against a busy channel (e.g. previous send still in progress).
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
