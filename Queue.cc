#ifndef QUEUE
#define QUEUE

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

enum PacketKind {
    DATA = 1,
    ACK = 2,
    WINDOW_UPDATE = 3
    };

class Queue : public cSimpleModule {
private:
    cPacketQueue buffer;          // cPacketQueue, not cQueue
    cMessage    *endServiceEvent;
    int          bufferSize;
    long         droppedPackets;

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
    void maybeMarkPacket(cPacket *pkt);
};

Define_Module(Queue);

Queue::Queue() : endServiceEvent(nullptr), droppedPackets(0) {}

Queue::~Queue() {
    cancelAndDelete(endServiceEvent);
}

void Queue :: maybeMarkPacket(cPacket *pkt){
    int threshold = (int) (bufferSize * 0.9); // 90% del buffer

    if (buffer.getLength() >= threshold) {

        if (!pkt->hasPar("ecn")) {
            pkt->addPar("ecn") = true;
        } else {
            pkt->par("ecn").setBoolValue(true);
        }
    }
}



void Queue::initialize() {
    buffer.setName("buffer");
    droppedPackets = 0;
    bufferSize     = par("bufferSize");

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

    // KEY FIX: ask the channel when it will finish transmitting this
    // packet — that is the earliest moment we can send the next one.
    // Using calculateDuration() BEFORE send() gave the wrong answer
    // when the channel was already busy with a previous packet.
    simtime_t txFinish =
        gate("out")->getTransmissionChannel()->getTransmissionFinishTime();
    scheduleAt(txFinish, endServiceEvent);

    bufferSizeVector.record(buffer.getLength());
}

void Queue::handleMessage(cMessage *msg) {

    if (msg == endServiceEvent) {
        // Channel just freed — send next packet if waiting
        if (!buffer.isEmpty()) {
            sendNext();
        }
        // else: server goes idle; next arriving packet will restart it
        bufferSizeVector.record(buffer.getLength());
        return;
    }

    // Incoming packet
    cPacket *pkt = check_and_cast<cPacket *>(msg);
   
   

    if (buffer.getLength() >= bufferSize) {
        // Buffer full → drop
        droppedPackets++;
        packetDropVector.record(droppedPackets);
        delete pkt;
        return;
    }
    
    if (pkt->getKind() == DATA){
    maybeMarkPacket(pkt);
    }

    buffer.insert(pkt);
    bufferSizeVector.record(buffer.getLength());

    // Restart idle server — but respect any ongoing transmission
    if (!endServiceEvent->isScheduled()) {
        cChannel  *ch      = gate("out")->getTransmissionChannel();
        simtime_t earliest = (ch && ch->isBusy())
                             ? ch->getTransmissionFinishTime()
                             : simTime();
        scheduleAt(earliest, endServiceEvent);
    }
}

#endif /* QUEUE */
