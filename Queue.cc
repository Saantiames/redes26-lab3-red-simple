#ifndef QUEUE
#define QUEUE

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

class Queue : public cSimpleModule {
private:
    cPacketQueue buffer;         
    cMessage    *endServiceEvent;
    int          bufferSize;
    long         droppedPackets;
    int          threshold;

    cOutVector   bufferSizeVector;
    cOutVector   packetDropVector;

public:
    Queue();
    virtual ~Queue();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
private:
    void sendNext();
};

Define_Module(Queue);

Queue::Queue() : endServiceEvent(nullptr), droppedPackets(0) {}

Queue::~Queue() {
    cancelAndDelete(endServiceEvent);
}


void Queue::initialize() {
    buffer.setName("buffer");
    droppedPackets = 0;
    bufferSize     = par("bufferSize");
    threshold      = (int) (bufferSize * 0.9);
    endServiceEvent = new cMessage("endService");

    bufferSizeVector.setName("bufferSize");
    packetDropVector.setName("packetDrops");
}

void Queue::finish() {
    recordScalar("Dropped packets", droppedPackets);
}

void Queue::sendNext() {
    cPacket *pkt = (cPacket *) buffer.pop();
    send(pkt, "out");

    simtime_t txFinish =
        gate("out")->getTransmissionChannel()->getTransmissionFinishTime();
    scheduleAt(txFinish, endServiceEvent);

    bufferSizeVector.record(buffer.getLength());
}

void Queue::handleMessage(cMessage *msg) {

    if (msg == endServiceEvent) {
        if (!buffer.isEmpty()) {
            sendNext();
        }
        bufferSizeVector.record(buffer.getLength());
        return;
    }

    cPacket *pkt = check_and_cast<cPacket *>(msg);
   
   

    if (buffer.getLength() >= bufferSize) {
        droppedPackets++;
        packetDropVector.record(droppedPackets);
        delete pkt;
        return;
    }

    if (buffer.getLength() >= threshold) {
        pkt->par("ecn").setBoolValue(true);
    }

    buffer.insert(pkt);
    bufferSizeVector.record(buffer.getLength());

    if (!endServiceEvent->isScheduled()) {
        cChannel  *ch      = gate("out")->getTransmissionChannel();
        simtime_t earliest = (ch && ch->isBusy())
                             ? ch->getTransmissionFinishTime()
                             : simTime();
        scheduleAt(earliest, endServiceEvent);
    }
}


#endif /* QUEUE */
