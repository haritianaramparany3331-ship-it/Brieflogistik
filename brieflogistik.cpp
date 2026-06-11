/**
 * brieflogistik.cpp
 * =================
 * Betriebssysteme Praktikum 4 – Brieflogistik-Simulation
 * Hochschule Darmstadt (h_da), SoSe 2026
 *
 * ARCHITEKTUR (1 + m + n + 1 Threads):
 *  ┌──────────────────┐        ┌──────────┐        ┌──────────┐
 *  │  Logistikzentrum │──────► │ Zusteller│──────► │ Empfänger│
 *  │  (1 Thread)      │  Puffer│ (m Thread│ Klingel│ (n Thread│
 *  └──────────────────┘        └──────────┘        └──────────┘
 *
 * SYNCHRONISATION (Kapitel 07+08 der Vorlesungsfolie):
 *  pthread_mutex_t  → schützt gemeinsame Datenstrukturen (krit. Abschnitt)
 *  sem_t (POSIX)    → koordiniert Logistik↔Zusteller und Zusteller↔Empfänger
 *
 * VARIANTEN der Empfänger (Aufgabe 4):
 *  a) Polling:     Empfänger prüft periodisch per usleep seinen Briefkasten
 *  b) Benachricht: Zusteller klingelt (sem_post); Empfänger bestätigt (sem_post)
 *
 * KOMPILIEREN:
 *   g++ -std=c++17 -Wall -pthread brieflogistik.cpp -o brieflogistik
 *
 * STARTEN (Beispiele für Durchsatz-Messung):
 *   ./brieflogistik -m 10 -n 100 -r 50000 -k 5 -v a -d 30
 *   ./brieflogistik -m 10 -n 100 -r 50000 -k 5 -v b -d 30
 *   ./brieflogistik -m  3 -n  20 -r 80000 -k 5 -v a -d 30
 *   ./brieflogistik -m  3 -n  20 -r 80000 -k 5 -v b -d 30
 */

#include <iostream>
#include <sstream>
#include <vector>
#include <string>
#include <algorithm>
#include <random>
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <time.h>

// ============================================================
// § 1  Konfiguration (alle Parameter über -m/-n/-r/-k/-v/-d)
// ============================================================
struct Konfiguration {
    int  m          = 3;       // Anzahl Zusteller-Threads
    int  n          = 10;      // Anzahl Empfänger-Threads
    int  r          = 100000;  // Brief-Rate: usleep-Intervall in µs (= 0,1 s)
    int  kapazitaet = 5;       // max. Briefe im Puffer eines Zustellers
    char variante   = 'a';     // 'a' = Polling, 'b' = Klingel/Semaphor
    int  dauer      = 30;      // Laufzeit in Sekunden
};

// ============================================================
// § 2  Datenstrukturen
// ============================================================

/**
 * Brief – minimale Einheit der Simulation.
 * Besteht aus Inhalt (String) + Empfänger-ID (Anforderung Pkt. 2).
 */
struct Brief {
    int         id;            // laufende ID zur Identifikation
    std::string inhalt;        // Nachrichtentext (beliebiger String)
    int         empfaenger_id; // Zieladresse: Index in briefkaesten[]
};

/**
 * Briefkasten – gehört einem Empfänger.
 *
 * Mutex:        schützt den Briefkasten-Vektor (kritischer Abschnitt).
 * klingel:      Semaphor (init=0). Zusteller postet, Empfänger wartet.
 *               → "Zusteller klingelt" aus Variante b.
 * bestaetigung: Semaphor (init=0). Empfänger postet, Zusteller wartet.
 *               → synchrone Quittierung, damit Zusteller weiterfahren kann.
 */
struct Briefkasten {
    int                id;
    std::vector<Brief> briefe;        // abgelegte Briefe
    pthread_mutex_t    mutex;         // schützt briefe-Vektor
    sem_t              klingel;       // Variante b: Zusteller → Empfänger
    sem_t              bestaetigung;  // Variante b: Empfänger → Zusteller
};

/**
 * Zusteller – besitzt einen eigenen Brief-Puffer fester Kapazität.
 *
 * mutex:           schützt den puffer-Vektor.
 * bereit:          Semaphor (init=1). 1 = bereit für Briefe, 0 = unterwegs.
 *                  Das Logistikzentrum wartet hier, bis der Zusteller zurück ist.
 * start_lieferung: Semaphor (init=0). Logistikzentrum → Zusteller:
 *                  "Puffer voll – starte Zustellung!"
 */
struct Zusteller {
    int                id;
    std::vector<Brief> puffer;          // Brief-Puffer (max. kapazitaet Einträge)
    pthread_mutex_t    mutex;           // schützt puffer-Vektor
    sem_t              bereit;          // 1 = Zusteller nimmt Briefe an
    sem_t              start_lieferung; // Signal: Zustellung starten
};

/**
 * ProgrammZustand – globaler Singleton.
 * Hält alle geteilten Ressourcen der Simulation.
 */
struct ProgrammZustand {
    Konfiguration            cfg;
    std::vector<Zusteller>   zusteller;     // m Zusteller-Objekte
    std::vector<Briefkasten> briefkaesten;  // n Briefkasten-Objekte

    std::atomic<int>  briefe_zugestellt{0}; // thread-sicherer Durchsatz-Zähler
    std::atomic<bool> laueft{true};         // Laufzeit-Flag (false → Shutdown)

    pthread_mutex_t   stdout_mutex;         // verhindert Zeichensalat auf cout
    struct timespec   start_zeit;
};

// Globale Instanz (Singleton-Muster, wie im Praktikum gefordert)
static ProgrammZustand gs;

// ============================================================
// § 3  Hilfsfunktionen
// ============================================================

/**
 * Thread-sicheres Ausgeben.
 * Ohne diesen Mutex würden mehrere Threads gleichzeitig in cout schreiben
 * und ihre Ausgaben würden sich vermischen (Race Condition auf stdout).
 */
static void ausgabe(const std::string& text) {
    pthread_mutex_lock(&gs.stdout_mutex);
    std::cout << text << "\n";
    pthread_mutex_unlock(&gs.stdout_mutex);
}

/**
 * Zufällige Pause zwischen min_us und max_us Mikrosekunden.
 * thread_local: jeder Thread hat seinen eigenen MT19937-Generator –
 * kein Mutex für den PRNG nötig, kein Bottleneck.
 */
static void zufaellig_schlafen(unsigned min_us, unsigned max_us) {
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<unsigned> dist(min_us, max_us);
    usleep(dist(rng));
}

/**
 * Vektor in-place zufällig mischen (für beliebige Zustellreihenfolge).
 */
template<typename T>
static void zufaellig_mischen(std::vector<T>& vec) {
    thread_local std::mt19937 rng{std::random_device{}()};
    std::shuffle(vec.begin(), vec.end(), rng);
}

// ============================================================
// § 4  Thread-Funktion: Empfänger – Variante A (Polling)
// ============================================================
/**
 * Der Empfänger schläft für ein zufälliges Intervall und schaut dann
 * aktiv in seinen Briefkasten. Das heißt: Er fragt periodisch ab
 * ("Polling"), ob neue Briefe da sind.
 *
 * "Aktives Warten" im Sinne der Vorlesung wäre ein Busy-Loop ohne sleep.
 * Hier nutzen wir usleep, was den Thread tatsächlich schlafen lässt und
 * die CPU freigibt → in der Praxis "passives Warten" mit Polling-Semantik.
 */
static void* empfaenger_thread_a(void* arg) {
    auto* bk = static_cast<Briefkasten*>(arg);

    while (gs.laueft.load(std::memory_order_relaxed)) {
        // Polling-Intervall: 200–600 ms (simuliert Lese-Gewohnheit des Empfängers)
        zufaellig_schlafen(200'000, 600'000);

        // Kritischer Abschnitt: Briefkasten unter Mutex leeren
        // (Mutex nötig, weil Zusteller gleichzeitig einwerfen könnte)
        pthread_mutex_lock(&bk->mutex);
        std::vector<Brief> gefunden;
        std::swap(gefunden, bk->briefe); // swap ist effizienter als copy+clear
        pthread_mutex_unlock(&bk->mutex);

        // Briefe ausgeben (außerhalb des Mutex – nicht länger als nötig sperren!)
        for (const Brief& b : gefunden) {
            std::ostringstream oss;
            oss << "[Empf." << bk->id << " | Var.A] Brief #" << b.id
                << " erhalten: \"" << b.inhalt << "\"";
            ausgabe(oss.str());
        }
    }
    return nullptr;
}

// ============================================================
// § 5  Thread-Funktion: Empfänger – Variante B (Benachrichtigung)
// ============================================================
/**
 * Der Empfänger blockiert passiv auf sem_wait(&bk->klingel).
 * sem_wait gibt die CPU frei – kein Busy-Waiting! Der Kernel weckt
 * den Thread erst auf, wenn der Zusteller sem_post(&bk->klingel) ruft.
 *
 * Synchrones Protokoll (Variante b):
 *   Zusteller:  [Brief einlegen] → sem_post(klingel) → sem_wait(bestaetigung)
 *   Empfänger:  sem_wait(klingel) → [Brief lesen] → sem_post(bestaetigung)
 *
 * Der Zusteller fährt ERST dann zum nächsten Empfänger weiter, wenn die
 * Bestätigung eingetroffen ist (synchrone Quittierung).
 */
static void* empfaenger_thread_b(void* arg) {
    auto* bk = static_cast<Briefkasten*>(arg);

    while (true) {
        // Passives Warten: Thread schläft, bis der Zusteller klingelt.
        // sem_wait() setzt den Thread in den blockierten Zustand (POSIX §sem_wait).
        sem_wait(&bk->klingel);

        // Shutdown-Signal: Schleife verlassen und Zusteller nicht blockieren
        if (!gs.laueft.load(std::memory_order_relaxed)) {
            sem_post(&bk->bestaetigung); // wartenden Zusteller freigeben
            break;
        }

        // Kritischer Abschnitt: Brief aus Briefkasten entnehmen
        pthread_mutex_lock(&bk->mutex);
        if (bk->briefe.empty()) {
            // Kann im Shutdown-Fall auftreten (spurious wakeup durch Shutdown-Post)
            pthread_mutex_unlock(&bk->mutex);
            sem_post(&bk->bestaetigung); // Zusteller trotzdem freigeben
            continue;
        }
        Brief b = bk->briefe.back();
        bk->briefe.pop_back();
        pthread_mutex_unlock(&bk->mutex);

        // Brief ausgeben
        std::ostringstream oss;
        oss << "[Empf." << bk->id << " | Var.B] Brief #" << b.id
            << " erhalten: \"" << b.inhalt << "\"";
        ausgabe(oss.str());

        // Empfang bestätigen → Zusteller darf weiterfahren
        // (sem_post weckt den im sem_wait blockierten Zusteller)
        sem_post(&bk->bestaetigung);
    }
    return nullptr;
}

// ============================================================
// § 6  Thread-Funktion: Zusteller
// ============================================================
/**
 * Lebenszyklus eines Zustellers:
 *  1. Warten auf "Puffer voll"-Signal vom Logistikzentrum.
 *  2. Briefe in zufälliger Reihenfolge ausliefern.
 *     → Fahrtzeiten per usleep simulieren.
 *     → Variante b: klingeln + auf Bestätigung warten.
 *  3. Puffer leeren, Bereitschaft signalisieren → zurück zu Schritt 1.
 *
 * Wichtig: Der Zusteller schreibt NIE selbst in seinen Puffer. Das tut
 * ausschließlich das Logistikzentrum. Deshalb ist der Mutex auf puffer
 * notwendig (Logistikzentrum schreibt, Zusteller liest – gleichzeitig möglich).
 */
static void* zusteller_thread(void* arg) {
    auto* z = static_cast<Zusteller*>(arg);

    while (true) {
        // Passives Warten: Logistikzentrum signalisiert "Puffer voll".
        // sem_wait(start_lieferung) blockiert, bis sem_post vom Logistikzentrum kommt.
        sem_wait(&z->start_lieferung);

        // Shutdown und leerer Puffer → sauber beenden
        if (!gs.laueft.load(std::memory_order_relaxed) && z->puffer.empty()) break;

        // Puffer-Kopie unter Mutex erstellen (Logistikzentrum darf NICHT
        // gleichzeitig schreiben, solange wir lesen)
        std::vector<Brief> zu_liefern;
        {
            pthread_mutex_lock(&z->mutex);
            zu_liefern = z->puffer; // Kopie des gesamten Pufferinhalts
            pthread_mutex_unlock(&z->mutex);
        }

        if (!zu_liefern.empty()) {
            std::ostringstream oss;
            oss << "[Zusteller " << z->id << "] Starte Zustellung: "
                << zu_liefern.size() << " Brief(e).";
            ausgabe(oss.str());
        }

        // Empfänger in BELIEBIGER Reihenfolge besuchen (Anforderung Pkt. 3)
        zufaellig_mischen(zu_liefern);

        for (const Brief& b : zu_liefern) {
            // Beim Shutdown keine neue Zustellung mehr beginnen. Das verhindert
            // in Variante b, dass ein Zusteller auf eine Bestätigung wartet,
            // nachdem der Empfänger-Thread bereits beendet wurde.
            if (!gs.laueft.load(std::memory_order_relaxed)) break;

            // Fahrtzeit zwischen Empfängern simulieren (50–400 ms zufällig)
            zufaellig_schlafen(50'000, 400'000);

            if (!gs.laueft.load(std::memory_order_relaxed)) break;

            Briefkasten* bk = &gs.briefkaesten[b.empfaenger_id];

            // Brief in den Briefkasten einwerfen (kritischer Abschnitt)
            pthread_mutex_lock(&bk->mutex);
            bk->briefe.push_back(b);
            pthread_mutex_unlock(&bk->mutex);

            // ── Variante B: Klingeln und auf Bestätigung warten ──────────
            if (gs.cfg.variante == 'b') {
                // Klingeln: Semaphor erhöhen → wartender Empfänger-Thread aufwecken
                sem_post(&bk->klingel);

                // Synchron warten: Zusteller ist so lange blockiert, bis der
                // Empfänger sem_post(bestaetigung) ruft.
                // → Anforderung "Wenn der Empfängerthread den Empfang bestätigt hat,
                //   kann der Zusteller weiterfahren." (Pkt. 4b der Aufgabe)
                sem_wait(&bk->bestaetigung);
            }

            // Zugestellten Brief für Durchsatz-Messung zählen
            gs.briefe_zugestellt.fetch_add(1, std::memory_order_relaxed);
        }

        // Puffer leeren (Logistikzentrum wird später neue Briefe eintragen)
        {
            pthread_mutex_lock(&z->mutex);
            z->puffer.clear();
            pthread_mutex_unlock(&z->mutex);
        }

        if (!zu_liefern.empty()) {
            ausgabe("[Zusteller " + std::to_string(z->id)
                    + "] Zustellung abgeschlossen. Zurück im Logistikzentrum.");
        }

        // Bereitschaft signalisieren:
        // sem_post(bereit) → Logistikzentrum wird aus sem_wait(bereit) entlassen
        // und kann wieder Briefe in diesen Zusteller laden.
        sem_post(&z->bereit);

        // Wenn der Zusteller beim Shutdown noch Briefe im Puffer hatte, landet er
        // nach dem Leeren sonst wieder bei sem_wait(start_lieferung) und würde
        // dort ohne weiteres Signal hängen bleiben.
        if (!gs.laueft.load(std::memory_order_relaxed)) break;
    }
    return nullptr;
}

// ============================================================
// § 7  Thread-Funktion: Logistikzentrum (Singleton)
// ============================================================
/**
 * Das Logistikzentrum ist der EINZIGE Produzent von Briefen.
 *
 * Algorithmus (Round-Robin über alle m Zusteller):
 *   Solange laueft:
 *     1. usleep(r) – Brief mit Rate r erzeugen.
 *     2. Brief mit zufälligem Empfänger und Inhalt erzeugen.
 *     3. Brief in den Puffer des aktuellen Zustellers legen (unter Mutex).
 *     4. Wenn Puffer voll:
 *          - sem_post(start_lieferung) → Zusteller losschicken.
 *          - Nächsten Zusteller auswählen (round-robin).
 *          - sem_wait(bereit_nächster) → blockiert, falls Zusteller noch unterwegs!
 *            Das ist das gewünschte Verhalten: "In diesem Zeitraum können keine
 *            weiteren Briefe akzeptiert werden." (Pkt. 3 der Aufgabe)
 *
 * Wichtig: Es gibt nur EINEN Logistikzentrum-Thread (Singleton), daher
 * gibt es keine Race Condition auf akt_zusteller selbst. Der Mutex auf
 * z->puffer ist dennoch nötig, weil der Zusteller-Thread den Puffer liest.
 */
static void* logistikzentrum_thread(void* /*arg*/) {
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<int> empf_dist(0, gs.cfg.n - 1);

    int brief_id      = 0;
    int akt_zusteller = 0; // aktueller Round-Robin-Index

    ausgabe("[Logistik] Gestartet. m=" + std::to_string(gs.cfg.m)
            + " n=" + std::to_string(gs.cfg.n)
            + " r=" + std::to_string(gs.cfg.r) + "µs"
            + " k=" + std::to_string(gs.cfg.kapazitaet));

    // Ersten Zusteller "besetzen": sem_wait stellt sicher, dass wir einen
    // freien Zusteller haben (init=1, läuft also sofort durch).
    sem_wait(&gs.zusteller[akt_zusteller].bereit);

    while (gs.laueft.load(std::memory_order_relaxed)) {
        // Brief-Erzeugungsrate: festes Intervall r Mikrosekunden (via usleep)
        usleep(static_cast<unsigned>(gs.cfg.r));

        if (!gs.laueft.load(std::memory_order_relaxed)) break;

        // Brief erzeugen: beliebiger String + zufällige Empfänger-ID (Pkt. 2)
        Brief neuer_brief;
        neuer_brief.id            = brief_id++;
        neuer_brief.empfaenger_id = empf_dist(rng);
        neuer_brief.inhalt        = "Hallo Empf." + std::to_string(neuer_brief.empfaenger_id)
                                    + " [Brief#" + std::to_string(neuer_brief.id) + "]";

        // Brief in Puffer des aktuellen Zustellers ablegen (kritischer Abschnitt)
        Zusteller* z = &gs.zusteller[akt_zusteller];
        int puffer_groesse;
        {
            pthread_mutex_lock(&z->mutex);
            z->puffer.push_back(neuer_brief);
            puffer_groesse = static_cast<int>(z->puffer.size());
            pthread_mutex_unlock(&z->mutex);
        }

        {
            std::ostringstream oss;
            oss << "[Logistik] Brief#" << neuer_brief.id
                << " → Zusteller" << akt_zusteller
                << " (Puffer: " << puffer_groesse << "/" << gs.cfg.kapazitaet << ")";
            ausgabe(oss.str());
        }

        // Wenn Puffer voll: Zusteller losschicken, zum nächsten wechseln
        if (puffer_groesse >= gs.cfg.kapazitaet) {
            // Zusteller-Thread aus sem_wait(start_lieferung) aufwecken
            sem_post(&z->start_lieferung);
            ausgabe("[Logistik] Puffer voll → Zusteller"
                    + std::to_string(akt_zusteller) + " losgeschickt.");

            // Nächsten Zusteller auswählen (Round-Robin, modulo m)
            akt_zusteller = (akt_zusteller + 1) % gs.cfg.m;

            // Warten bis nächster Zusteller verfügbar ist.
            // Falls dieser noch unterwegs ist (bereit==0), BLOCKIERT das
            // Logistikzentrum hier passiv – kein Busy-Waiting!
            sem_wait(&gs.zusteller[akt_zusteller].bereit);
        }
        // Else: Puffer noch nicht voll → gleicher Zusteller, nächster Brief
    }

    ausgabe("[Logistik] Beendet.");
    return nullptr;
}

// ============================================================
// § 8  Thread-Funktion: Durchsatz-Messung
// ============================================================
/**
 * Gibt jede Sekunde den aktuellen Durchsatz (Briefe/s) aus.
 * Nutzt den atomaren Zähler gs.briefe_zugestellt.
 */
static void* messung_thread(void* /*arg*/) {
    int vorheriger_wert = 0;

    while (gs.laueft.load(std::memory_order_relaxed)) {
        sleep(1);
        int aktuell = gs.briefe_zugestellt.load(std::memory_order_relaxed);
        int delta   = aktuell - vorheriger_wert;
        vorheriger_wert = aktuell;

        std::ostringstream oss;
        oss << "=== Durchsatz: " << delta
            << " Briefe/s | Gesamt bisher: " << aktuell << " ===";
        ausgabe(oss.str());
    }
    return nullptr;
}

// ============================================================
// § 9  Signal-Handler (Ctrl+C / SIGTERM)
// ============================================================
/**
 * Nur das Laufzeit-Flag setzen – sem_post auf Vektoren ist im
 * Signal-Handler nicht async-signal-safe (da std::vector kein POD).
 * Das eigentliche Aufwecken der Threads erfolgt in main().
 */
static void signal_handler(int /*sig*/) {
    gs.laueft.store(false, std::memory_order_relaxed);
}

// ============================================================
// § 10  Initialisierung und Aufräumen
// ============================================================
static void initialisiere(const Konfiguration& cfg) {
    gs.cfg = cfg;
    pthread_mutex_init(&gs.stdout_mutex, nullptr);
    clock_gettime(CLOCK_MONOTONIC, &gs.start_zeit);

    // n Briefkästen anlegen und initialisieren
    gs.briefkaesten.resize(cfg.n);
    for (int i = 0; i < cfg.n; ++i) {
        auto& bk = gs.briefkaesten[i];
        bk.id = i;
        pthread_mutex_init(&bk.mutex, nullptr);
        // init=0: zunächst keine Klingel und keine Bestätigung ausstehend
        sem_init(&bk.klingel,      0, 0);
        sem_init(&bk.bestaetigung, 0, 0);
    }

    // m Zusteller anlegen und initialisieren
    gs.zusteller.resize(cfg.m);
    for (int i = 0; i < cfg.m; ++i) {
        auto& z = gs.zusteller[i];
        z.id = i;
        pthread_mutex_init(&z.mutex, nullptr);
        sem_init(&z.bereit,          0, 1); // init=1: sofort bereit für Briefe
        sem_init(&z.start_lieferung, 0, 0); // init=0: warte auf Logistikzentrum
    }
}

static void beraeume_auf() {
    for (auto& bk : gs.briefkaesten) {
        pthread_mutex_destroy(&bk.mutex);
        sem_destroy(&bk.klingel);
        sem_destroy(&bk.bestaetigung);
    }
    for (auto& z : gs.zusteller) {
        pthread_mutex_destroy(&z.mutex);
        sem_destroy(&z.bereit);
        sem_destroy(&z.start_lieferung);
    }
    pthread_mutex_destroy(&gs.stdout_mutex);
}

// ============================================================
// § 11  Verwendungshinweis
// ============================================================
static void usage(const char* prog) {
    std::cout
        << "Verwendung: " << prog << " [Optionen]\n\n"
        << "  -m INT   Anzahl Zusteller-Threads           (Default: 3)\n"
        << "  -n INT   Anzahl Empfänger-Threads            (Default: 10)\n"
        << "  -r INT   Brief-Rate in µs (usleep-Intervall) (Default: 100000 = 0.1s)\n"
        << "  -k INT   Pufferkapazität pro Zusteller       (Default: 5)\n"
        << "  -v a|b   Empfänger-Variante                  (Default: a)\n"
        << "             a = Polling (periodisch nachschauen)\n"
        << "             b = Klingel/Semaphor (passives Warten)\n"
        << "  -d INT   Laufzeit in Sekunden                (Default: 30)\n"
        << "  -h       Diese Hilfe anzeigen\n\n"
        << "Messungs-Beispiele (Aufgabenstellung):\n"
        << "  " << prog << " -m 10 -n 100 -r 50000 -k 5 -v a -d 30  # Komb. 1, Var. a\n"
        << "  " << prog << " -m 10 -n 100 -r 50000 -k 5 -v b -d 30  # Komb. 1, Var. b\n"
        << "  " << prog << " -m  3 -n  20 -r 80000 -k 5 -v a -d 30  # Komb. 2, Var. a\n"
        << "  " << prog << " -m  3 -n  20 -r 80000 -k 5 -v b -d 30  # Komb. 2, Var. b\n";
}

// ============================================================
// § 12  main
// ============================================================
int main(int argc, char* argv[]) {
    Konfiguration cfg;
    int opt;

    // Kommandozeilenargumente parsen (POSIX getopt)
    while ((opt = getopt(argc, argv, "m:n:r:k:v:d:h")) != -1) {
        switch (opt) {
        case 'm': cfg.m          = std::atoi(optarg); break;
        case 'n': cfg.n          = std::atoi(optarg); break;
        case 'r': cfg.r          = std::atoi(optarg); break;
        case 'k': cfg.kapazitaet = std::atoi(optarg); break;
        case 'v': cfg.variante   = optarg[0];          break;
        case 'd': cfg.dauer      = std::atoi(optarg); break;
        case 'h': usage(argv[0]); return 0;
        default:  usage(argv[0]); return 1;
        }
    }

    // Eingabe validieren
    if (cfg.m <= 0 || cfg.n <= 0 || cfg.r <= 0 || cfg.kapazitaet <= 0 || cfg.dauer <= 0) {
        std::cerr << "Fehler: Alle numerischen Parameter muessen > 0 sein.\n";
        return 1;
    }
    if (cfg.variante != 'a' && cfg.variante != 'b') {
        std::cerr << "Fehler: Variante muss 'a' oder 'b' sein.\n";
        return 1;
    }

    std::cout << "=== Brieflogistik-Simulation ===\n"
              << "  Zusteller   m : " << cfg.m          << "\n"
              << "  Empfaenger  n : " << cfg.n          << "\n"
              << "  Rate        r : " << cfg.r          << " µs\n"
              << "  Kapazitaet  k : " << cfg.kapazitaet << " Briefe/Zusteller\n"
              << "  Variante      : " << cfg.variante   << "\n"
              << "  Laufzeit      : " << cfg.dauer      << " s\n"
              << "================================\n";

    // Signal-Handler registrieren (kein SA_RESTART → sleep() wird unterbrochen)
    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT,  &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    // Globalen Zustand initialisieren (Semaphore, Mutexe, Vektoren)
    initialisiere(cfg);

    // ── Threads erzeugen ──────────────────────────────────────────────
    // Kleiner Stack (128 KB) ist für diese einfachen Threads ausreichend
    // und spart virtuellen Adressraum bei großen n.
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setstacksize(&attr, 128 * 1024);

    std::vector<pthread_t> alle_threads;
    alle_threads.reserve(2 + cfg.m + cfg.n);

    // 1× Logistikzentrum-Thread (Singleton)
    pthread_t logistik_tid;
    pthread_create(&logistik_tid, &attr, logistikzentrum_thread, nullptr);
    alle_threads.push_back(logistik_tid);

    // m× Zusteller-Threads
    for (int i = 0; i < cfg.m; ++i) {
        pthread_t tid;
        pthread_create(&tid, &attr, zusteller_thread, &gs.zusteller[i]);
        alle_threads.push_back(tid);
    }

    // n× Empfänger-Threads (je nach Variante a oder b)
    void* (*empf_func)(void*) = (cfg.variante == 'b')
                                ? empfaenger_thread_b
                                : empfaenger_thread_a;
    for (int i = 0; i < cfg.n; ++i) {
        pthread_t tid;
        pthread_create(&tid, &attr, empf_func, &gs.briefkaesten[i]);
        alle_threads.push_back(tid);
    }

    // 1× Durchsatz-Messungs-Thread
    pthread_t mess_tid;
    pthread_create(&mess_tid, &attr, messung_thread, nullptr);
    alle_threads.push_back(mess_tid);

    pthread_attr_destroy(&attr);

    // ── Laufzeit abwarten (SIGINT unterbricht sleep(1)) ───────────────
    for (int i = 0; i < cfg.dauer && gs.laueft.load(); ++i)
        sleep(1);

    // ── Graceful Shutdown: alle blockierten Threads aufwecken ─────────
    gs.laueft.store(false, std::memory_order_seq_cst);
    ausgabe("\n[main] Shutdown eingeleitet...");

    // Logistikzentrum aufwecken (wartet ggf. auf bereit eines Zustellers)
    // Zusteller aufwecken (warten auf start_lieferung vom Logistikzentrum)
    for (auto& z : gs.zusteller) {
        sem_post(&z.bereit);
        sem_post(&z.start_lieferung);
    }

    // Variante-B-Empfänger aufwecken (warten auf klingel)
    // Zusteller-Threads aufwecken, die auf bestaetigung warten
    if (cfg.variante == 'b') {
        for (auto& bk : gs.briefkaesten) {
            // Im schlechtesten Fall warten mehrere Zusteller gleichzeitig auf
            // denselben Empfänger. Deshalb pro Empfänger genug Signale für alle
            // möglichen wartenden Zusteller schicken.
            for (int i = 0; i < cfg.m; ++i) {
                sem_post(&bk.klingel);
                sem_post(&bk.bestaetigung);
            }
        }
    }

    // Auf alle Threads warten (sichert sauberes Beenden)
    for (pthread_t tid : alle_threads)
        pthread_join(tid, nullptr);

    // ── Abschlussbericht ──────────────────────────────────────────────
    struct timespec end_zeit{};
    clock_gettime(CLOCK_MONOTONIC, &end_zeit);
    double elapsed = static_cast<double>(end_zeit.tv_sec  - gs.start_zeit.tv_sec)
                   + static_cast<double>(end_zeit.tv_nsec - gs.start_zeit.tv_nsec) * 1e-9;
    int gesamt = gs.briefe_zugestellt.load();

    std::cout << "\n=== ABSCHLUSSBERICHT ===\n"
              << "  Variante            : " << cfg.variante   << "\n"
              << "  Zusteller (m)       : " << cfg.m          << "\n"
              << "  Empfaenger (n)      : " << cfg.n          << "\n"
              << "  Zugestellte Briefe  : " << gesamt         << "\n"
              << "  Laufzeit            : " << elapsed        << " s\n"
              << "  Ø Durchsatz         : "
              << static_cast<double>(gesamt) / elapsed        << " Briefe/s\n"
              << "=======================\n";

    beraeume_auf();
    return 0;
}
