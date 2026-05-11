#ifndef SINK
#define SINK

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

class Sink : public cSimpleModule {
private:
    cStdDev   delayStats;
    cOutVector delayVector;
public:
    Sink();
    virtual ~Sink();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
};

Define_Module(Sink);

Sink::Sink()  {}
Sink::~Sink() {}

void Sink::initialize() {
    delayStats.setName("TotalDelay");
    delayVector.setName("Delay");
}

void Sink::finish() {
    recordScalar("Avg delay",        delayStats.getMean());
    recordScalar("Number of packets", delayStats.getCount());
}

void Sink::handleMessage(cMessage *msg) {
    // End-to-end delay = arrival time − creation time
    simtime_t delay = simTime() - msg->getCreationTime();
    delayStats.collect(delay);
    delayVector.record(delay);
    delete msg;
}

#endif /* SINK */
