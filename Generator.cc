#ifndef GENERATOR
#define GENERATOR

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

class Generator : public cSimpleModule {
private:
    cMessage  *sendMsgEvent;
    cStdDev    transmissionStats;
public:
    Generator();
    virtual ~Generator();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
};

Define_Module(Generator);

Generator::Generator() : sendMsgEvent(nullptr) {}

Generator::~Generator() {
    cancelAndDelete(sendMsgEvent);
}

void Generator::initialize() {
    transmissionStats.setName("TotalTransmissions");
    sendMsgEvent = new cMessage("sendEvent");
    // First generation
    scheduleAt(simTime() + par("generationInterval"), sendMsgEvent);
}

void Generator::finish() {}

void Generator::handleMessage(cMessage *msg) {
    if (msg == sendMsgEvent) {
        // Create a packet with the configured byte size.
        // The byte length is what DatarateChannels use to compute
        // serialisation (transmission) delay: delay = bits / datarate.
        cPacket *pkt = new cPacket("packet");
        pkt->setByteLength(par("packetByteSize").intValue());
        send(pkt, "out");

        // Schedule next packet generation
        scheduleAt(simTime() + par("generationInterval"), sendMsgEvent);
    }
}

#endif /* GENERATOR */
