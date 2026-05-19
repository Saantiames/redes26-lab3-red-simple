#ifndef TRANSPORT_TX
#define TRANSPORT_TX

#include <string.h>
#include <omnetpp.h>

using namespace omnetpp;

/**
 * TransportTx  —  Transporte del lado del emisor con control de flujo y congestión basados en ventana
 * ══════════════════════════════════════════════════════════════════════════════════════
 *
 * Variables de ventana
 * ────────────────
 *  rwnd          Ventana del receptor. Establecida por TransportRx en cada paquete de feedback.
 *                Refleja el espacio libre en paquetes en el búfer receptor.
 *
 *  cwnd          Ventana de congestión. Mantenida localmente por TransportTx.
 *                Empieza en 1 y sube o baja dependiendo de señales de congestión:
 *                  • No hay congestión → Incremento aditivo (AI): cwnd += 1 por cada ACK
 *                  • Hay congestión    → Decremento multiplicativo (MD): cwnd = max(1, cwnd/2)
 *
 *  effectiveWindow = min(rwnd, cwnd)
 *
 *  inFlight      Paquetes mandados pero todavía no confirmados por un paquete de feedback.
 *
 * Regla de envío
 * ─────────
 *  while (inFlight < effectiveWindow && !buffer.isEmpty()) sendNextPacket();
 *
 * Formato del paquete de feedback (cPacket)
 * ─────────────────────────────────
 *  kind        = 0  →  no hay congestión
 *  kind        = 1  →  congestión detectada por el receptor
 *  byteLength  →  valor rwnd (slots libres en el búfer rx, en paquetes)
 *
 * Cableado de gates (compuertas)
 * ───────────
 *  fromApp       ← Generator.out
 *  toNet$o (out) → queue.in           (ruta de salida de datos)
 *  toNet$i (in)  ← feedbackQueue.out  (ruta de retorno de feedback)
 */

class TransportTx : public cSimpleModule {
private:
    // ── Búfer Tx ────────────────────────────────────────────
    cPacketQueue  buffer;
    int           bufferSize;
    long          droppedPackets;

    // ── Channel service event ────────────────────────────────
    cMessage     *endServiceEvent;

    // ── Estado de ventana ─────────────────────────────────────────
    int           rwnd;      // ventana del receptor (paquetes) — actualizada desde feedback
    double        cwnd;      // ventana de congestión (paquetes) — mantenida localmente
    int           inFlight;  // paquetes mandados pero todavía no confirmados

    // ── Instrumentación ──────────────────────────────────────
    cOutVector    bufferSizeVector;
    cOutVector    packetDropVector;
    cOutVector    rwndVector;
    cOutVector    cwndVector;
    cOutVector    inFlightVector;
    cOutVector    effectiveWindowVector;

public:
    TransportTx();
    virtual ~TransportTx();

protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);

private:
    int  effectiveWindow() const { return std::min(rwnd, (int)cwnd); }
    void trySendPackets();
    void sendOnePacket();
    void onFeedback(cPacket *fb);
    void recordWindows();
};

// con esto le decimos a omnet q hacer
Define_Module(TransportTx);

TransportTx::TransportTx()
    : endServiceEvent(nullptr),
      bufferSize(0), droppedPackets(0),
      rwnd(1), cwnd(1.0), inFlight(0) {}

TransportTx::~TransportTx() {
    cancelAndDelete(endServiceEvent);
}

void TransportTx::initialize() {
    bufferSize = par("bufferSize");
    buffer.setName("txBuffer");

    // Arrancamos conservadores hasta que llegue el primer paquete
    cwnd     = 1.0;
    rwnd     = 1;
    inFlight = 0;

    endServiceEvent = new cMessage("endService");

    bufferSizeVector.setName("bufferSize");
    packetDropVector.setName("packetDrops");
    rwndVector.setName("rwnd");
    cwndVector.setName("cwnd");
    inFlightVector.setName("inFlight");
    effectiveWindowVector.setName("effectiveWindow");
}

void TransportTx::finish() {
    recordScalar("TX dropped packets", droppedPackets);
    recordScalar("cwnd final",         cwnd);
    recordScalar("rwnd final",         rwnd);
}

void TransportTx::handleMessage(cMessage *msg) {

    // Primero verificamos si es un mensaje de fin de servicio
    // Ptimer caso: Canal terminó una transmisión → intentamos mandar más
    if (msg == endServiceEvent) {
        trySendPackets();
        bufferSizeVector.record(buffer.getLength());
        return;
    }
    // Si no, verificamos si es un paquete de feedback llegando del canal de return
    else if (msg->arrivedOn("toNet$i")) {
        cPacket *fb = check_and_cast<cPacket *>(msg);
        onFeedback(fb);
        return;
    }

    // Si no era un paquete de feedback ni de fin de servicio, sabemos por 
    // descarte que es un paquete que tenemos que enviar de la app y vamos
    // a intentar guardarlo en el buffer
    cPacket *pkt = check_and_cast<cPacket *>(msg);
    // si se nos llenó el búfer, dropeamos insta nashe
    if (buffer.getLength() >= bufferSize) {
        droppedPackets++;
        packetDropVector.record(droppedPackets);
        delete pkt;
        return;
    }
    // si tenemos el bufer libre, lo insertamos
    buffer.insert(pkt);
    bufferSizeVector.record(buffer.getLength());

    // Empezamos a mandar si el canal esta quieto
    if (!endServiceEvent->isScheduled()) {
        trySendPackets();
    }
}

// Regla fundamental de envío:  while (inFlight < min(rwnd, cwnd) && !buffer.isEmpty())
void TransportTx::trySendPackets() {
    while (inFlight < effectiveWindow() && !buffer.isEmpty()) {
        cChannel *ch = gate("toNet$o")->getTransmissionChannel();
        if (ch && ch->isBusy()) {
            // Canal ocupado — agendamos despertar el programa cuando se desocupe
            if (!endServiceEvent->isScheduled()) {
                scheduleAt(ch->getTransmissionFinishTime(), endServiceEvent);
            }
            break;
        }
        sendOnePacket();
    }
    recordWindows();
}

void TransportTx::sendOnePacket() {
    cPacket *pkt = (cPacket *) buffer.pop();
    send(pkt, "toNet$o");
    inFlight++;

    // Rearmamos el service event para cuando esta transmisión termine
    simtime_t txFinish =
        gate("toNet$o")->getTransmissionChannel()->getTransmissionFinishTime();
    scheduleAt(txFinish, endServiceEvent);

    bufferSizeVector.record(buffer.getLength());
    inFlightVector.record(inFlight);
}

// ── onFeedback ───────────────────────────────────────────────
// Codificación de feedback (establecida por TransportRx):
//   fb->getByteLength()  →  rwnd
//   fb->getKind()        →  0 = OK,  1 = congestionado
void TransportTx::onFeedback(cPacket *fb) {
    // Decodificamos rwnd del feedback
    int newRwnd = (int) fb->getByteLength();
    // No me gusta esta solución, pero lo dejo a criterio de ustedes si quieren
    // dejar simple el diseño o quieren complejizarlo
    // El profe me dijo que mientras expliquemos nuestra decisión y razonemos 
    // sobre ella, está bien.
    rwnd = (newRwnd >= 1) ? newRwnd : 1;    // Dejamos mínimo en 1 para evitar deadlock

    // Si recibimos confirmación de un paquete, sabemos que no está en vuelo -> bajamos contador nuestro 
    if (inFlight > 0) inFlight--;

    // Actualizamos cwnd basado en señal de congestión
    // nota: usamos EV para debug
    if (fb->getKind() == 1) {
        // MD
        cwnd = std::max(1.0, cwnd / 2.0);
        EV << "TransportTx [CONGESTION] cwnd → " << cwnd << "\n";
    } else {
        // AI (cap en bufferSize)
        // Esto está raro porque hace un +1 siempre
        // idealmente estaría bueno tener un treshold como en Tahoe
        // y crecer exponencialmente hasta ese treshold
        cwnd = std::min((double)bufferSize, cwnd + 1.0);
        EV << "TransportTx [OK] cwnd → " << cwnd << "\n";
    }

    EV << "  rwnd=" << rwnd
       << "  effectiveWindow=" << effectiveWindow()
       << "  inFlight=" << inFlight << "\n";

    //consumimos el mensaje
    delete fb;

    // Se pudo haber abierto la ventana -> intentamos mandar más paquetes
    if (!endServiceEvent->isScheduled()) {
        trySendPackets();
    }
    recordWindows();
}

void TransportTx::recordWindows() {
    rwndVector.record(rwnd);
    cwndVector.record(cwnd);
    effectiveWindowVector.record(effectiveWindow());
    inFlightVector.record(inFlight);
}

#endif /* TRANSPORT_TX */
