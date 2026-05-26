#ifndef TRANSPORT_RX
#define TRANSPORT_RX

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

/**
 * TransportRx  —  Transporte del lado receptor con feedback rwnd
 * ══════════════════════════════════════════════════════════
 *
 * Responsabilidades
 * ────────────────
 *  • Almacena temporalmente paquetes de datos entrantes y los drena hacia el sink.
 *  • Después de cada paquete recibido, envía un paquete de feedback devuelta a TransportTx.
 *
 * Computación rwnd
 * ─────────────────
 *  rwnd = bufferSize - buffer.getLength()
 *
 *  Este es el número de slots libres en el búfer receptor.
 *  Es enviado en cada paquete de feedback para que TransportTx pueda aplicar
 *  control de flujo (effectiveWindow = min(rwnd, cwnd)).
 *
 * Codificación de paquetes de feedback
 * ────────────────────────
 *  fb->setByteLength(rwnd)  — rwnd en paquetes, establecido en el campo length
 *  fb->setKind(0 or 1)      — señal de congestión, establecida en el campo kind
 *
 * Cableado de gates (compuertas)
 * ───────────
 *  toNet$i (in)   ← queue.out          (ruta de salida de datos)
 *  toNet$o (out)  → feedbackQueue.in   (ruta de retorno de feedback)
 *  toApp          → sink.in            (drenaje de datos)
 */

class TransportRx : public cSimpleModule {
private:
    // ── Búfer Rx ────────────────────────────────────────────
    cPacketQueue  buffer;
    int           bufferSize;
    long          droppedPackets;

    // ── Service event del canal (se drena al Sink) ────────────────
    cMessage     *endServiceEvent;

    // ── Contador ─────────────────────────────────────────────
    long          packetsReceived;

    // ── Instrumentación ──────────────────────────────────────
    cOutVector    bufferSizeVector;
    cOutVector    packetDropVector;
    cOutVector    rwndVector;
    cOutVector    feedbackKindVector;
    cPacketQueue  feedbackQueue;
    cMessage     *sendFeedbackEvent;
public:
    TransportRx();
    virtual ~TransportRx();

protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);

private:
    int  computeRwnd() const { return bufferSize - buffer.getLength(); };
    void sendNext();
    void sendFeedback(int kind);
};

Define_Module(TransportRx);

TransportRx::TransportRx()
    : endServiceEvent(nullptr),
      bufferSize(0), droppedPackets(0),
      packetsReceived(0) {}

TransportRx::~TransportRx() {
    cancelAndDelete(endServiceEvent);
    cancelAndDelete(sendFeedbackEvent);
}

void TransportRx::initialize() {
    bufferSize          = par("bufferSize");

    buffer.setName("rxBuffer");
    endServiceEvent = new cMessage("endService");

    bufferSizeVector.setName("bufferSize");
    packetDropVector.setName("packetDrops");
    rwndVector.setName("rwnd");
    feedbackKindVector.setName("feedbackKind");

    feedbackQueue.setName("feedbackBuffer");
    sendFeedbackEvent = new cMessage("sendFeedback");
}

void TransportRx::finish() {
    recordScalar("RX dropped packets", droppedPackets);
    recordScalar("Packets received",   packetsReceived);
}

void TransportRx::handleMessage(cMessage *msg) {
    // Caso a: Nos llega un End-of-service -> termino de enviarse el paquete 
    // anterior al sink -> mandamos otro
    if (msg == endServiceEvent) {
        if (!buffer.isEmpty()) {
            sendNext();
        }
        bufferSizeVector.record(buffer.getLength());
        return;
    }

    // Caso b: Nos llega un mensaje de sendFeedbackEvent -> mandamos el próximo feedback
    else if (msg == sendFeedbackEvent) {
        if (!feedbackQueue.isEmpty()) {
            cPacket *fb = (cPacket *) feedbackQueue.pop();
            EV << "TransportRx: feedback sent — rwnd=" << fb->getByteLength()
               << "  kind=" << fb->getKind() << "\n";
            send(fb, "toNet$o");

            // Si quedan más, agendamos el próximo
            if (!feedbackQueue.isEmpty()) {
                cChannel *ch = gate("toNet$o")->findTransmissionChannel();
                simtime_t time = (ch->isBusy())
                                 ? ch->getTransmissionFinishTime()
                                 : simTime();
                scheduleAt(time, sendFeedbackEvent);
            }
        }
        return;
    }

    // Si no es EOS ni feedback, asumimos que recibimos paquete de la red en toNet$i
    cPacket *pkt = check_and_cast<cPacket *>(msg);
    packetsReceived++;
    int kind = pkt->getKind();
    if (computeRwnd() <= 0) {
        // Búfer lleno — drop y le avisamos a Tx
        droppedPackets++;
        packetDropVector.record(droppedPackets);
        delete pkt;
    } else {
        buffer.insert(pkt);
        bufferSizeVector.record(buffer.getLength());

        if (!endServiceEvent->isScheduled()) {
            scheduleAt(simTime(), endServiceEvent);
        }
    }
    // ── Política de feedback (decisión de diseño) ───────────────────────────────────────
    // TransportRx envía un paquete de feedback packet cada N paquetes de datos.
    // Si bien en TCP hay un feedback por cada mensaje por piggybacking con el ACK,
    // nuestro protocolo no cuenta con acks por mensaje, por ende la cantidad de feedback
    // queda a decisión nuestra como decisión de diseño.
    // Enviamos un feedback por cada paquete recibido, por dos motivos:
    // 1) Más fácil de implementar y entender (feedback inmediato)
    // 2) Máxima información para que Tx pueda reaccionar rápido ante cambios en rw
    // otra decisión implicaría mayor complejidad y un control menos fino a cambio de
    // menor overhead de feedback
    // Además, se envía un feedback tanto cuando llega bien un paquete como 
    // cuando se descarta. Si bien no hay lógica implementada de feedbacks de 
    // paquetes descartados, hay que avisarle a Tx que el rwnd es 0.
    // Acá también se enmarca una segunda decisión de diseño: control de
    // congestión. Si la queue intermedia marcó el paquete con ECN, le avisamos
    // a Tx que hay congestión. Esto se profundiza en sendFeedback.
    sendFeedback(kind);
}


void TransportRx::sendNext() {
    cPacket *pkt = (cPacket *) buffer.pop();
    send(pkt, "toApp");

    cChannel *ch = gate("toApp")->getTransmissionChannel();

    simtime_t time = (ch->isBusy())
                        ? ch->getTransmissionFinishTime()
                        : simTime();
    scheduleAt(time, endServiceEvent);

    bufferSizeVector.record(buffer.getLength());
}

// Decisión de diseño: estructura del paquete de feedback
// Manda un paquete de feedback que tiene:
//   byteLength = rwnd
//   kind       = 0 (OK) o 1 (congestionado)
void TransportRx :: sendFeedback(int kind) {
    int rwnd = computeRwnd();         // slots libres en el búfer

    cPacket *fb = new cPacket("feedback");
    fb->setByteLength(rwnd);          // codificamos rwnd en el campo length
    fb->setKind(kind);                // codificamos señal de congestión en kind
    
    fb->addPar("ecn") = (kind == 1);
    feedbackQueue.insert(fb);

    // agendar envío del feedback si no hay uno ya agendado
    if (!sendFeedbackEvent->isScheduled()) {
        cChannel *ch = gate("toNet$o")->findTransmissionChannel();
        simtime_t time = (ch->isBusy()) ? ch->getTransmissionFinishTime() : simTime();
        scheduleAt(time, sendFeedbackEvent);
    }

    rwndVector.record(rwnd);
    feedbackKindVector.record(kind);

    EV << "TransportRx: feedback queued — rwnd=" << rwnd
       << "  kind=" << kind
       << "  bufOcc=" << buffer.getLength() << "/" << bufferSize << "\n";
}

#endif /* TRANSPORT_RX */
