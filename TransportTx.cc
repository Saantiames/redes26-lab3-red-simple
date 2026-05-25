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
    long          droppedPackets;

    // ── Channel service event ────────────────────────────────
    cMessage     *endServiceEvent;

    // ── Estado de ventana ─────────────────────────────────────────
    int           rwnd;      // ventana del receptor (paquetes) — actualizada desde feedback
    double        cwnd;      // ventana de congestión (paquetes) — mantenida localmente
    int           inFlight;  // paquetes mandados pero todavía no confirmados
    double        ssthresh;
    // agregar en la clase privada:
    bool inCongestion;


    // ── Instrumentación ──────────────────────────────────────
    cOutVector    packetDropVector;
    cOutVector    ssthreshVector;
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
    droppedPackets(0),
      rwnd(1), cwnd(1.0), ssthresh(0.0), 
      inFlight(0) {}

TransportTx::~TransportTx() {
    cancelAndDelete(endServiceEvent);
}

void TransportTx::initialize() {
    ssthresh   = par("ssthresh");    // umbral inicial, configurado en el .ned
    // decisión de diseño: usar un threshold al estilo tahoe/reno, explicado en 
    // como implementamos el control de congestión.
    buffer.setName("txBuffer");

    // Arrancamos conservadores hasta que llegue el primer paquete
    // Decisión de diseño: como no sabemos el tamaño exacto del buffer del 
    // receptor hasta que nos avise, nos parece obligatorio arrancar lo más
    // conservadores posibles: effectiveWindow = 1 (cwnd=1, rwnd=1).
    cwnd     = 1.0;
    rwnd     = 1;
    inFlight = 0;
    inCongestion = false;

    endServiceEvent = new cMessage("endService");

    packetDropVector.setName("packetDrops");
    rwndVector.setName("rwnd");
    cwndVector.setName("cwnd");
    ssthreshVector.setName("ssthresh");
    inFlightVector.setName("inFlight");
    effectiveWindowVector.setName("effectiveWindow");
}

void TransportTx::finish() {
    recordScalar("TX dropped packets", droppedPackets);
    recordScalar("cwnd final",         cwnd);
    recordScalar("ssthresh final",     ssthresh);
    recordScalar("rwnd final",         rwnd);
}

void TransportTx::handleMessage(cMessage *msg) {
    // Primero verificamos si es un mensaje de fin de servicio
    // Ptimer caso: Canal terminó una transmisión → intentamos mandar más
    if (msg == endServiceEvent) {
        trySendPackets();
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
    // inicializamos parametro de congestión en false
    pkt->addPar("ecn") = false;
    buffer.insert(pkt);

    // Empezamos a mandar si el canal esta quieto
    if (!endServiceEvent->isScheduled()) {
        trySendPackets();
    }
}

// Regla fundamental de envío:  while (inFlight < min(rwnd, cwnd) && !buffer.isEmpty())
void TransportTx::trySendPackets() {
    while (inFlight < effectiveWindow() && !buffer.isEmpty()) {
        cChannel *ch = gate("toNet$o")->getTransmissionChannel();
        if (ch->isBusy()) {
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
}

// ── onFeedback ───────────────────────────────────────────────
// Codificación de feedback (establecida por TransportRx):
//   fb->getByteLength()  →  rwnd
//   fb->getKind()        →  0 = OK,  1 = congestionado
void TransportTx::onFeedback(cPacket *fb) {
    // Decisión de diseño: dejamos un mínimo de rwnd=1 para evitar deadlock
    // Esto es una solución muy simple pero tiene el riesgo de pérdida de 
    // paquetes. Esta es la famosa solución stop and wait: si el búfer 
    // receptor esta al límite, reducimos la ventana efectiva al mínimo pisible
    // cosa de ralentizar al máximo la emisión, pero sin detenerla por completo
    // y así evitando el problema del deadlock.
    rwnd = std::max(1, (int) fb->getByteLength());

    // Si recibimos confirmación de un paquete, sabemos que no está en vuelo 
    // -> bajamos contador nuestro 
    if (inFlight > 0) inFlight--;

    // Actualizamos cwnd basado en señal de congestión
    // nota: usamos EV para debug
    if (fb->getKind() == 1) {
        // decisión de diseño: aplicamos MD:
        // a la ventana de congestión: cada vez que recibimos un paquete de
        //                             feedback con señal de congestión.
        // al threshold: solo la primera vez, hasta que la cola se 
        //               descongestione.
        // esto permite por un lado evitar pérdida de paquetes si la cola se llena
        // y por otro lado recuperarnos rápido una vez que la congestión se alivie.
        double oldcwnd = cwnd;
        cwnd     = std::max(1.0, cwnd / 1.1);
        if (!inCongestion) {
            inCongestion = true;
            ssthresh = std::max(1.0, oldcwnd / 2.0);
            EV << "TransportTx [CONGESTION] cwnd → " << cwnd << "\n";
        }
    // decisión de diseño: si cwnd es menor al treshold, vamos en slow start
    // hasta alcanzar el threshold. Esto nos da un inicio rápido con cuidado
    // de no sobrecargar la red.
    } else if (cwnd < ssthresh) {
        // sabemos que terminó la congestion si recibimos un paquete sin ECN
        // por tanto, reseteamos la flag de congestión.
        inCongestion = false;
        // slow start: es exponencial porque cada feedback incrementa en 1 el
        // cwnd, y hay un feedback por paquete, entonces 1000 paquetes mandados
        // aumentan en 1000 el cwnd. Entonces en la práctica se duplica el cwnd
        cwnd += 1.0;
        EV << "TransportTx [SLOW START] cwnd?" << cwnd << "\n";
    // decisión de diseño: si cwnd es mayor o igual al treshold, aumentamos
    // en AI. Con esto tenemos una ventana de congestión más estable.
    } 
    else {
        inCongestion = false;
        cwnd += (1.0 / cwnd);
        EV << "TransportTx [CONG AVOID] cwnd:" << cwnd << "\n";
    }

    EV << "  rwnd=" << rwnd
       << "  effectiveWindow=" << effectiveWindow()
       << "  inFlight=" << inFlight << "\n";

    //consumimos el mensaje
    delete fb;

    // Se pudo haber abierto la ventana -> intentamos mandar más paquetes
    // Podría entenderse esto como decisión de diseño porque podríamos no 
    // ponerlo y la simulación andaría igual: nos parece más correcto y
    // eficiente intentar mandar más paquetes apenas recibimos un feedback que
    // podría abrir la ventana, en vez de esperar a que se desocupe el canal o
    // a que llegue un nuevo paquete de la app para intentar mandar. 
    // Esto permite reaccionar más rápido ante cambios en rwnd y cwnd.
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
