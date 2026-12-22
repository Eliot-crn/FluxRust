# Index de la documentation

Ordre de lecture pour un agent :
1. `../AGENTS.md` — règles des agents, interdits, commandes, format des tâches et des remises.
2. `../readmeIA.md` — règles de code du dépôt et API actuelle.
3. `PROJECT_STATUS.md` — phase en cours, backlog, bloquants.
4. `SDK_REQUIREMENTS.md` — décisions du propriétaire (font foi), questions ouvertes, contradictions.
5. `AI_AGENT_PROTOCOL.md` — orchestration, ponytail, audit de repli.
6. `../FLUXRUST_MASTER_DEVELOPMENT_v2.2.md` — plan directeur (anglais), sections citées par les autres documents.

Spécifications et décisions (les fichier:ligne cités dans les documents des phases A à C valent pour le commit `dc9b177` ; ils dérivent dès que le code change) :
- `decisions/ADR-0001-domaines-de-panne-et-droits.md` — domaines de panne, niveaux d'exécution, droits, budgets (tient lieu de `FAULT_ISOLATION_MODEL.md`).
- `JOURNAL_STORAGE_SPEC.md` — exigences du journal (JRN-01 à JRN-42).
- `decisions/ADR-0002-trame-can-fd-et-enveloppe.md` — trame CAN classique et FD, enveloppe horodatée à la source.
- `decisions/ADR-0003-crates-manifeste-et-modules.md` — un seul crate runtime, manifeste en valeur Rust, inscription statique.
- `MODULE_CONTRACTS.md` — contrat des modules (MOD-01 à MOD-44) : manifeste, cycle de vie, `ModuleContext`, liens, budgets.
- `CAN_FABRIC_SPEC.md` — bus CAN logiciel et bus virtuel déterministe (FAB-01 à FAB-26 ; FAB-26 levée par l'ADR-0008).
- `decisions/ADR-0004-carte-des-protocoles-et-pack-exemple.md` — carte des 7 familles de protocoles, protocole d'exemple Pico (tient lieu de `PROTOCOL_MODULES.md`).
- `DEMONSTRATOR_AND_BENCHMARKS.md` — démonstrateur SDK et méthode de mesure.
- `PROFILES_AND_VALUES.md` — profils, latences et valeurs proposés à partir de la campagne au calme de D-09a (D-09b). Réponses du propriétaire à QP-01 à QP-15 reçues le 22/12/2026 : valeurs validées comme repères (QP-14) ; dans le code depuis D-12a et D-12b : le plancher VAL-31 et la rétention de 24 heures, dans `crates/app` seulement. Complété le 22/12/2026 : profils et latences de réception et arrêt sur signal (VAL-05 à VAL-08, VAL-44 à VAL-56), validés comme repères le même jour (QP-16 et QP-17 : A). Complété encore le 22/12/2026 après la mesure du journal en format v2 : VAL-57 à VAL-60 proposées, tables v2 du §7.2, QP-18 posée puis répondue le même jour (option C précisée : repères gardés, écart documenté).
- `DECISIONS_ATTENDUES.md` — résumé d'une page pour le propriétaire : les quinze questions sur `PROFILES_AND_VALUES.md`, en langage simple, et la trace de ses réponses du 22/12/2026 ; en fin de document, les deux questions nouvelles QP-16 et QP-17 et leurs réponses du même jour, puis QP-18 (journal en format v2) et sa réponse du même jour (option C précisée : repères gardés, écart documenté).
- `decisions/ADR-0005-api-du-journal-v1.md` — API publique du journal v1 (erreurs sans SQLite, capture, sessions, trous).
- `decisions/ADR-0006-delai-de-demarrage-et-cascade.md` — délai de démarrage au manifeste et cascade `Degrade`.
- `decisions/ADR-0007-fin-abonnement-panne.md` — fin d'un abonnement : distinguer la panne du bus de son arrêt.
- `decisions/ADR-0008-journal-v2-can-fd.md` — format v2 du journal : trames CAN FD et distantes enregistrées, séquence et session, migration en place, cause `bus_en_panne`.

Guides :
- `ARCHITECTURE.md` — carte des crates, couches, trajets d'une trame et d'un message, domaines de panne.
- `GUIDE_DEVELOPPEUR.md` — ajouter un pack, du modèle à l'assemblage dans `app`.

Rapports :
- `reports/PHASE_A_BASELINE.md` — état de départ vérifié et défaillances du journal.
- `reports/audits/` — registre des audits.
  - `audits/2026-12-22-dependances.md` — sécurité des dépendances à `924f153`, **sans réseau** (ni `cargo-audit` ni base RustSec) : inventaire des 43 crates, SQLite embarqué 3.46.0 et ses CVE connues, surface d'usage, constats DEP-01 à DEP-10 (aucun bloquant).
- `reports/mesures/` — relevés de mesure, chacun avec sa sortie brute :
  - `2026-12-21-d09a-premiere-courbe.md` — outillage et première courbe (D-09a), machine non isolée ;
  - `2026-12-21-d09a-campagne-calme.md` — la même campagne, machine au calme ;
  - `2026-12-22-reception-arret-registre.md` — M1 en réception refaite après D-11a, M6 (arrêt de l'enregistreur sur signal), M5b refait après D-11b ; remplace les §4.1 et §4.8 des deux rapports du 21/12 ;
  - `2026-12-22-journal-v2-fd.md` — M7 : journal en format v2 avec des trames CAN FD, trois lancements à `426eb9d`, **machine chargée** ; octets par trame en v2, débits et clôtures face aux repères de la v1 (QP-18) ; ne remplace aucun rapport ;
  - `2026-12-19-mesures-anterieures.md` — mesures du banc externe et de l'ancien code, non refaites (sans sortie brute).

Doc humaine : `../README.md`. CI (non exécutée, dépôt local) : `../.github/workflows/ci.yml`.
