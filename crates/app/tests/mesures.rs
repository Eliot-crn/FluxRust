//! Mesures D-09a et D-12c : outillage et première courbe. Les mesures sont `#[ignore]` ; commande :
//! `cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --test-threads=1 --skip m5_registre_profondeur_limite`
//! (M5b, plus de 30 s, se lance seul avec `--exact m5_registre_profondeur_limite`).
//! Une ligne par résultat sur la sortie standard : `MESURE;<mesure>;<champ>=<valeur>;…`.
//! Ce fichier mesure : il ne propose et ne fixe aucune valeur (Q-43). Les constantes ci-dessous sont des
//! entrées de mesure, ni des cibles, ni des valeurs par défaut, ni des seuils du produit.
//! Écart au cahier : la variable `MESURE_REDUITE` (n'importe quelle valeur) réduit durées, répétitions et
//! nombres pour vérifier qu'une mesure tourne de bout en bout ; chaque ligne porte alors `reduit=1`.

use fluxrust_core::{
    Budgets, CanDriver, CanFrame, Dependance, IdBus, Manifeste, PointAcces, Version,
};
use fluxrust_pack_pico_liaison::{self as liaison, Cote, ReglagesLiaison};
use fluxrust_pack_pico_requete::{
    self as requete, ErreurRequete, ReglagesRepondeur, Reponse, Requete, Session,
};
use fluxrust_runtime::{
    lien_memoire, point_entree, verifier, AbonnementCan, Assemblage, Bilan, CompteursAbonnement,
    CompteursModule, ConfigBus, ErreurEmission, EtatModule, Fabric, FinAbonnement, GenreLien,
    Horloge, Inscription, Instantane, Liaison, LienAssemble, Livraison, ModuleALancer, Orchestre,
    PointEntree, Politique, ReglagesLien, ReglagesVirtuels, ReseauVirtuel, Ressources,
};
use journal::{enregistrer_bus, Compteurs, EtatSession, Journal, Niveau, ReglagesCapture};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

/// Entrées de mesure. Ni cibles, ni valeurs par défaut, ni seuils du produit (Q-43).
const PALIER_DEPART: u64 = 1_000; // trames par seconde
const PALIERS_MAX: usize = 16;
const DUREE_PALIER: Duration = Duration::from_secs(1);
const REPETITIONS: usize = 3;
const LIMITE_MESURE: Duration = Duration::from_secs(120); // au-delà : mesure abandonnée, « non terminée »

// Autres entrées de mesure (réseau, bus, échéances).
const CAPACITE_RESEAU: usize = 1_024;
const CAPACITE_EMISSION: usize = 16;
const CAPACITE_ABONNE: usize = 1_024;
const GRAINE: u64 = 1;
const ECHEANCE_EMISSION: Duration = Duration::from_secs(1);
const ECHEANCE_LIEN: Duration = Duration::from_secs(1);
const FRAIN_ENREGISTREUR: Duration = Duration::from_secs(10);
const ECHEANCE_EMISSION_M2: Duration = Duration::from_secs(30);
// Échéances des réglages de D-08d : elles ne bornent pas le cas nominal.
const ECHEANCE_TRAME: Duration = Duration::from_secs(1);
const ECHEANCE_REMISE: Duration = Duration::from_millis(500);
const ECOUTE: Duration = Duration::from_millis(100);
const ECHEANCE_REPONSE: Duration = Duration::from_millis(500);
const ECHEANCE_REQUETE: Duration = Duration::from_secs(5);
const PAS_SURVEILLANCE: Duration = Duration::from_millis(10);
const LIMITE_MISE_EN_MARCHE: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------------------------
// Aides
// ---------------------------------------------------------------------------------------------

fn reduit() -> bool {
    static R: OnceLock<bool> = OnceLock::new();
    *R.get_or_init(|| std::env::var_os("MESURE_REDUITE").is_some())
}
fn repetitions() -> usize {
    if reduit() {
        1
    } else {
        REPETITIONS
    }
}
fn duree_palier() -> Duration {
    if reduit() {
        Duration::from_millis(200)
    } else {
        DUREE_PALIER
    }
}
fn paliers_max() -> usize {
    if reduit() {
        4
    } else {
        PALIERS_MAX
    }
}
/// Un nombre d'éléments, réduit en mode réduit.
fn echelle(n: u64) -> u64 {
    if reduit() {
        (n / 20).max(10)
    } else {
        n
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Centiles {
    n: usize,
    p50: u64,
    p95: u64,
    p99: u64,
    max: u64,
}

/// Centiles par rang le plus proche (A7) : `p` donne l'élément de rang `ceil(p × n / 100)`.
/// Trie `v`. `None` si `v` est vide.
fn centiles(v: &mut [u64]) -> Option<Centiles> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    let n = v.len();
    let rang = |p: usize| v[(p * n).div_ceil(100).max(1) - 1];
    Some(Centiles {
        n,
        p50: rang(50),
        p95: rang(95),
        p99: rang(99),
        max: v[n - 1],
    })
}

/// Règle d'arrêt de l'outil (A8) : le palier suivant (double), ou `None` si le débit obtenu passe sous
/// 90 % de l'offert ou si le dernier palier est atteint. Ce n'est pas un seuil du produit.
fn palier_suivant(rang: usize, offert: u64, obtenu: u64) -> Option<u64> {
    if rang + 1 >= paliers_max() || obtenu.saturating_mul(10) < offert.saturating_mul(9) {
        None
    } else {
        Some(offert.saturating_mul(2))
    }
}

/// Un champ : nom et valeur.
fn c(nom: &str, valeur: impl std::fmt::Display) -> (&str, String) {
    (nom, valeur.to_string())
}

/// Une ligne `MESURE;<mesure>;<champ>=<valeur>;…` sur la sortie standard.
fn ligne(mesure: &str, champs: &[(&str, String)]) {
    let mut s = format!("MESURE;{mesure}");
    for (k, v) in champs {
        s.push_str(&format!(";{k}={v}"));
    }
    if reduit() {
        s.push_str(";reduit=1");
    }
    println!("{s}");
    let _ = std::io::stdout().flush();
}

const LAT: [&str; 5] = [
    "lat_n",
    "lat_p50_ns",
    "lat_p95_ns",
    "lat_p99_ns",
    "lat_max_ns",
];
const ECHANGE: [&str; 5] = [
    "echange_n",
    "echange_p50_ns",
    "echange_p95_ns",
    "echange_p99_ns",
    "echange_max_ns",
];

/// Les cinq champs de centiles ; `n` seul si l'échantillon est vide.
fn champs_centiles(noms: [&'static str; 5], v: &mut [u64]) -> Vec<(&'static str, String)> {
    match centiles(v) {
        None => vec![(noms[0], "0".to_string())],
        Some(k) => vec![
            (noms[0], k.n.to_string()),
            (noms[1], k.p50.to_string()),
            (noms[2], k.p95.to_string()),
            (noms[3], k.p99.to_string()),
            (noms[4], k.max.to_string()),
        ],
    }
}

/// Crête de mémoire résidente du processus (`VmHWM`), en octets.
fn vmhwm() -> String {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmHWM:").map(str::to_string))
        })
        .and_then(|l| {
            l.split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok())
        })
        .map_or_else(|| "indisponible".to_string(), |ko| (ko * 1024).to_string())
}

struct Garde(&'static str);

impl Drop for Garde {
    fn drop(&mut self) {
        ligne(self.0, &[c("vmhwm_octets", vmhwm())]);
    }
}

/// Refuse le profil de débogage ; imprime `VmHWM` en sortie de portée.
/// `VmHWM` est la crête du processus entier, donc cumulative d'une mesure à la suivante.
fn garde(mesure: &'static str) -> impl Drop {
    if cfg!(debug_assertions) {
        panic!("{mesure} : une mesure se lance en --release");
    }
    Garde(mesure)
}

/// Borne une attente par `LIMITE_MESURE` (règle 4 de `readmeIA.md`).
async fn borne<T>(f: impl std::future::Future<Output = T>) -> Option<T> {
    timeout(LIMITE_MESURE, f).await.ok()
}

/// Nanosecondes depuis un instant de base commun au processus.
fn ns() -> u64 {
    static BASE: OnceLock<Instant> = OnceLock::new();
    u64::try_from(BASE.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn lire_ns(octets: &[u8]) -> u64 {
    octets
        .get(..8)
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .map_or(0, u64::from_le_bytes)
}

/// Base sous `CARGO_TARGET_TMPDIR` (A11) : un dossier neuf, créé ici, effacé par `effacer`.
fn dossier(etiquette: &str) -> PathBuf {
    let d = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("d09a-{}-{etiquette}", std::process::id()));
    effacer(&d);
    std::fs::create_dir_all(&d).expect("dossier de mesure");
    d
}

/// Efface les fichiers de l'essai, puis son dossier (ceux que l'essai a lui-même créés).
fn effacer(d: &Path) {
    if let Ok(entrees) = std::fs::read_dir(d) {
        for e in entrees.flatten() {
            let _ = std::fs::remove_file(e.path());
        }
    }
    let _ = std::fs::remove_dir(d);
}

/// Taille cumulée des fichiers `.db`, taille du `-wal` s'il existe, présence d'un `-shm`.
/// Base ouverte, le `-wal` n'est pas tronqué après un repli : `.db` + `-wal` majore l'espace occupé.
fn tailles(d: &Path) -> (u64, Option<u64>, bool) {
    let (mut db, mut wal, mut shm) = (0, None, false);
    if let Ok(entrees) = std::fs::read_dir(d) {
        for e in entrees.flatten() {
            let nom = e.file_name().to_string_lossy().to_string();
            let octets = e.metadata().map_or(0, |m| m.len());
            if nom.ends_with("-wal") {
                wal = Some(wal.unwrap_or(0) + octets);
            } else if nom.ends_with("-shm") {
                shm = true;
            } else if nom.ends_with(".db") {
                db += octets;
            }
        }
    }
    (db, wal, shm)
}

// ---------------------------------------------------------------------------------------------
// Essais des aides (non ignorés)
// ---------------------------------------------------------------------------------------------

#[test]
fn centiles_par_rang_le_plus_proche() {
    assert_eq!(centiles(&mut []), None);
    let un = centiles(&mut [7]).expect("un élément");
    assert_eq!((un.n, un.p50, un.p95, un.p99, un.max), (1, 7, 7, 7, 7));
    let mut v: Vec<u64> = (1..=100).map(|i| (i * 37) % 101).collect();
    v.sort_unstable();
    assert_eq!(
        v,
        (1..=100).collect::<Vec<u64>>(),
        "le désordre doit être une permutation"
    );
    let mut v: Vec<u64> = (1..=100).map(|i| (i * 37) % 101).collect();
    let k = centiles(&mut v).expect("cent éléments");
    assert_eq!((k.n, k.p50, k.p95, k.p99, k.max), (100, 50, 95, 99, 100));
    let deux = centiles(&mut [9, 3]).expect("deux éléments");
    assert_eq!((deux.p50, deux.max), (3, 9));
}

#[test]
fn palier_suivant_double_puis_s_arrete() {
    assert_eq!(palier_suivant(0, 1_000, 1_000), Some(2_000));
    assert_eq!(palier_suivant(0, 1_000, 900), Some(2_000));
    assert_eq!(palier_suivant(0, 1_000, 899), None);
    assert_eq!(palier_suivant(paliers_max() - 1, 1_000, 1_000), None);
    assert_eq!(palier_suivant(paliers_max() - 2, 1_000, 1_000), Some(2_000));
}

// ---------------------------------------------------------------------------------------------
// M0 — environnement
// ---------------------------------------------------------------------------------------------

#[test]
#[ignore]
fn m0_environnement() {
    let _g = garde("m0_environnement");
    ligne(
        "m0_environnement",
        &[
            c(
                "available_parallelism",
                std::thread::available_parallelism().map_or(0, usize::from),
            ),
            c("debug_assertions", cfg!(debug_assertions)),
            c("cargo_target_tmpdir", env!("CARGO_TARGET_TMPDIR")),
            c("taille_canframe_octets", std::mem::size_of::<CanFrame>()),
            c("palier_depart_par_s", PALIER_DEPART),
            c("paliers_max", PALIERS_MAX),
            c("duree_palier_ns", DUREE_PALIER.as_nanos()),
            c("repetitions", REPETITIONS),
            c("limite_mesure_ns", LIMITE_MESURE.as_nanos()),
            c("graine", GRAINE),
            c("capacite_reseau", CAPACITE_RESEAU),
            c("capacite_emission", CAPACITE_EMISSION),
        ],
    );
}

// ---------------------------------------------------------------------------------------------
// M1 — bus logiciel
// ---------------------------------------------------------------------------------------------

struct Montage {
    fabric: Fabric,
    bus: IdBus,
    reseau: ReseauVirtuel,
    horloge: Horloge,
}

/// Un réseau neuf (réglages neutres, graine fixe), un bus classique, une `Fabric`.
async fn montage(delai_frein: Duration) -> Montage {
    let reseau = ReseauVirtuel::new(
        "mesure",
        GRAINE,
        ReglagesVirtuels::neutres(CAPACITE_RESEAU, false),
    )
    .expect("réseau virtuel");
    let horloge = Horloge::nouvelle();
    let mut fabric = Fabric::new(horloge);
    let config = ConfigBus {
        nom: "mesure".to_string(),
        backend_id: "virtuel".to_string(),
        fd_autorise: false,
        capacite_emission: CAPACITE_EMISSION,
        delai_frein,
        attente_reconnexion: Duration::from_millis(100),
        seuil_degrade: 3,
    };
    let bus = fabric
        .ajouter_bus(config, reseau.noeud())
        .await
        .expect("bus");
    Montage {
        fabric,
        bus,
        reseau,
        horloge,
    }
}

fn trame_horodatee(octets: usize) -> CanFrame {
    let mut d = vec![0u8; octets];
    if let Some(t) = d.get_mut(..8) {
        t.copy_from_slice(&ns().to_le_bytes());
    }
    CanFrame::new(0x100, false, &d).expect("trame")
}

struct Lu {
    lat: Vec<u64>,
    livrees: u64,
    perdues: u64,
    fin: FinAbonnement,
    compteurs: CompteursAbonnement,
}

/// L'abonné : lit jusqu'à la fin de son abonnement, compte les trames et les pertes, range une latence par trame.
fn abonne(mut abo: AbonnementCan) -> JoinHandle<Lu> {
    tokio::spawn(async move {
        let (mut lat, mut livrees, mut perdues) = (Vec::new(), 0u64, 0u64);
        let fin = loop {
            match abo.suivante().await {
                Ok(Livraison::Trame(t)) => {
                    lat.push(ns().saturating_sub(lire_ns(t.trame.data())));
                    livrees += 1;
                }
                Ok(Livraison::Perte(n)) => perdues += n,
                Err(f) => break f,
            }
        };
        Lu {
            lat,
            livrees,
            perdues,
            fin,
            compteurs: abo.compteurs(),
        }
    })
}

struct Point {
    duree: Duration,
    acceptees: u64,
    /// `ErreurEmission` dans l'ordre : file pleine, échéance, déconnecté, arrêté, invalide, droit ; puis erreurs du nœud.
    erreurs: [u64; 7],
    drain: bool,
    lu: Lu,
    inst: Instantane,
    saturees: u64,
}

fn rang_erreur(e: ErreurEmission) -> usize {
    match e {
        ErreurEmission::FilePleine => 0,
        ErreurEmission::Echeance => 1,
        ErreurEmission::BusDeconnecte => 2,
        ErreurEmission::BusArrete => 3,
        ErreurEmission::TrameInvalide => 4,
        ErreurEmission::DroitRefuse => 5,
    }
}

/// Un point du bus. `reception` : les trames viennent d'un second nœud du réseau ; sinon d'un émetteur
/// du bus (identité 1, l'abonné a l'identité 2). `offert` : trames par seconde, `None` = boucle fermée.
async fn point_bus(
    reception: bool,
    offert: Option<u64>,
    capacite: usize,
    duree: Duration,
) -> Point {
    let Montage {
        fabric,
        bus,
        reseau,
        ..
    } = montage(Duration::ZERO).await;
    let abo = fabric
        .abonner(bus, 2, &[], &[], Politique::Telemetrie, capacite, false)
        .await
        .expect("abonnement");
    let tache = abonne(abo);
    let emetteur = fabric.emetteur(bus, 1).expect("émetteur");
    let mut noeud = reception.then(|| reseau.noeud());
    let mut tic = tokio::time::interval(Duration::from_millis(1));
    let (mut acceptees, mut erreurs) = (0u64, [0u64; 7]);
    let debut = Instant::now();
    'point: loop {
        let par_tic = match offert {
            Some(o) => {
                tic.tick().await;
                (o / 1000).max(1)
            }
            None => 1,
        };
        for _ in 0..par_tic {
            if debut.elapsed() >= duree {
                break 'point;
            }
            let trame = trame_horodatee(8);
            match noeud.as_mut() {
                Some(n) => match n.send(trame).await {
                    Ok(()) => acceptees += 1,
                    Err(_) => erreurs[6] += 1,
                },
                None => match emetteur.emettre(trame, ECHEANCE_EMISSION).await {
                    Ok(()) => acceptees += 1,
                    Err(e) => erreurs[rang_erreur(e)] += 1,
                },
            }
        }
    }
    let duree_reelle = debut.elapsed();
    // Réception : attendre que le bus ait tiré toutes les trames déposées dans sa file de nœud.
    let mut drain = true;
    if reception {
        let attente = async {
            while fabric.instantane(bus).map_or(0, |i| i.recues) < reseau.compteurs().livrees {
                sleep(Duration::from_millis(1)).await;
            }
        };
        drain = timeout(Duration::from_secs(5), attente).await.is_ok();
        sleep(Duration::from_millis(20)).await;
    }
    let inst = fabric.instantane(bus).expect("instantané");
    let saturees = reseau.compteurs().saturees;
    drop(emetteur);
    drop(noeud);
    fabric.arreter().await;
    let lu = tache.await.expect("tâche de l'abonné");
    Point {
        duree: duree_reelle,
        acceptees,
        erreurs,
        drain,
        lu,
        inst,
        saturees,
    }
}

/// Débit obtenu par seconde : émissions acceptées (émission) ou `recues` du bus (réception).
fn obtenu(reception: bool, p: &Point) -> u64 {
    let n = if reception {
        p.inst.recues
    } else {
        p.acceptees
    };
    (n as f64 / p.duree.as_secs_f64()) as u64
}

fn champs_point(reception: bool, p: &mut Point) -> Vec<(&'static str, String)> {
    let vus = (p.inst.emises + p.inst.recues) as i64;
    let mut ch = vec![
        c("obtenu_par_s", obtenu(reception, p)),
        c("duree_ns", p.duree.as_nanos()),
        c("acceptees", p.acceptees),
        c("err_file_pleine", p.erreurs[0]),
        c("err_echeance", p.erreurs[1]),
        c("err_deconnecte", p.erreurs[2]),
        c("err_arrete", p.erreurs[3]),
        c("err_invalide", p.erreurs[4]),
        c("err_droit", p.erreurs[5]),
        c("err_noeud", p.erreurs[6]),
        c("livrees", p.lu.livrees),
        c("perdues", p.lu.perdues),
        c(
            "vues_bus_moins_livrees_et_perdues",
            vus - (p.lu.livrees + p.lu.perdues) as i64,
        ),
        c("abo_livrees", p.lu.compteurs.livrees),
        c("abo_perdues", p.lu.compteurs.perdues),
        c("fin_abonnement", format!("{:?}", p.lu.fin)),
        c("bus_emises", p.inst.emises),
        c("bus_recues", p.inst.recues),
        c("bus_rejetees", p.inst.rejetees),
        c("bus_perdues", p.inst.perdues),
        c("bus_filtrees", p.inst.filtrees),
        c("bus_echeances", p.inst.echeances),
        c("bus_en_file", p.inst.en_file),
        c("reseau_saturees", p.saturees),
        c("drain", p.drain),
    ];
    ch.extend(champs_centiles(LAT, &mut p.lu.lat));
    ch
}

async fn paliers(mesure: &'static str, reception: bool) {
    let _g = garde(mesure);
    let mut offert = PALIER_DEPART;
    for rang in 0..paliers_max() {
        // Échauffement du palier, non compté.
        if borne(point_bus(
            reception,
            Some(offert),
            CAPACITE_ABONNE,
            duree_palier(),
        ))
        .await
        .is_none()
        {
            ligne(
                mesure,
                &[
                    c("palier", rang),
                    c("offert_par_s", offert),
                    c("etat", "non_terminee"),
                ],
            );
            return;
        }
        let mut obtenus = Vec::new();
        for rep in 0..repetitions() {
            let Some(mut p) = borne(point_bus(
                reception,
                Some(offert),
                CAPACITE_ABONNE,
                duree_palier(),
            ))
            .await
            else {
                ligne(
                    mesure,
                    &[
                        c("palier", rang),
                        c("offert_par_s", offert),
                        c("rep", rep),
                        c("etat", "non_terminee"),
                    ],
                );
                return;
            };
            obtenus.push(obtenu(reception, &p));
            let mut ch = vec![c("palier", rang), c("offert_par_s", offert), c("rep", rep)];
            ch.extend(champs_point(reception, &mut p));
            ligne(mesure, &ch);
        }
        obtenus.sort_unstable();
        match palier_suivant(rang, offert, obtenus[obtenus.len() / 2]) {
            Some(s) => offert = s,
            None => break,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m1_bus_emission_par_paliers() {
    paliers("m1_bus_emission_par_paliers", false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m1_bus_reception_par_paliers() {
    paliers("m1_bus_reception_par_paliers", true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m1_bus_capacite_de_file() {
    let mesure = "m1_bus_capacite_de_file";
    let _g = garde(mesure);
    for capacite in [16usize, 64, 256, 1_024, 4_096, 65_536] {
        if borne(point_bus(false, None, capacite, duree_palier()))
            .await
            .is_none()
        {
            ligne(
                mesure,
                &[c("capacite_abonne", capacite), c("etat", "non_terminee")],
            );
            return;
        }
        for rep in 0..repetitions() {
            let Some(mut p) = borne(point_bus(false, None, capacite, duree_palier())).await else {
                ligne(
                    mesure,
                    &[
                        c("capacite_abonne", capacite),
                        c("rep", rep),
                        c("etat", "non_terminee"),
                    ],
                );
                return;
            };
            let mut ch = vec![c("capacite_abonne", capacite), c("rep", rep)];
            ch.extend(champs_point(false, &mut p));
            ligne(mesure, &ch);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// M2 — enregistreur
// ---------------------------------------------------------------------------------------------

/// Un point de l'enregistreur : `n` trames de `octets` octets, bus à frein long, capture de `niveau`.
async fn point_journal(
    niveau: Niveau,
    n: u64,
    octets: usize,
    etiquette: &str,
) -> Vec<(&'static str, String)> {
    let dos = dossier(etiquette);
    let Montage {
        fabric,
        bus,
        horloge,
        ..
    } = montage(FRAIN_ENREGISTREUR).await;
    let (politique, capacite) = match niveau {
        Niveau::Strict => (Politique::Strict, 1_024),
        Niveau::Telemetrie => (Politique::Telemetrie, 65_536),
    };
    let abo = fabric
        .abonner(bus, 2, &[], &[], politique, capacite, false)
        .await
        .expect("abonnement");
    let capture = tokio::spawn(enregistrer_bus(
        dos.join("mesure.db"),
        "mesure",
        ReglagesCapture {
            niveau,
            tentatives: 1,
            retention: None,
        },
        horloge,
        abo,
        std::future::pending(),
        Duration::from_secs(2),
    ));
    let emetteur = fabric.emetteur(bus, 1).expect("émetteur");
    let donnees = vec![0xA5u8; octets];
    let trame = CanFrame::new(0x100, false, &donnees).expect("trame");
    let (mut acceptees, mut refusees) = (0u64, 0u64);
    let t0 = Instant::now();
    for _ in 0..n {
        match emetteur.emettre(trame, ECHEANCE_EMISSION_M2).await {
            Ok(()) => acceptees += 1,
            Err(_) => refusees += 1,
        }
    }
    let t1 = Instant::now();
    drop(emetteur);
    fabric.arreter().await;
    let bilan = capture.await.expect("tâche de capture");
    let t2 = Instant::now();
    let (db, wal, shm) = tailles(&dos);
    effacer(&dos);
    let mut ch = vec![
        c("niveau", niveau.texte()),
        c("n", n),
        c("octets_utiles", octets),
        c("emises_acceptees", acceptees),
        c("emissions_refusees", refusees),
        c("emission_ns", (t1 - t0).as_nanos()),
        c("cloture_ns", (t2 - t1).as_nanos()),
        c("total_ns", (t2 - t0).as_nanos()),
        c("taille_db_octets", db),
        c("wal_present", wal.is_some()),
        c("taille_wal_octets", wal.unwrap_or(0)),
        c("shm_present", shm),
    ];
    let (etat, compteurs, trous): (String, Option<Compteurs>, u64) = match bilan {
        Ok(b) => (b.etat.texte().to_string(), Some(b.compteurs), b.trous),
        Err(journal::ErreurCapture::Perte { cause, bilan }) => (
            format!("perte:{}", cause.texte()),
            Some(bilan.compteurs),
            bilan.trous,
        ),
        Err(e) => (format!("erreur:{e}"), None, 0),
    };
    ch.push(c("etat_session", etat));
    if let Some(k) = compteurs {
        ch.push(c("observees", k.observees));
        ch.push(c("commitees", k.commitees));
        ch.push(c("perdues", k.perdues));
        ch.push(c(
            "observees_egal_commitees_plus_perdues",
            k.observees == k.commitees + k.perdues,
        ));
        ch.push(c("trous", trous));
        ch.push(c(
            "ecrites_par_s",
            (k.commitees as f64 / (t2 - t0).as_secs_f64()) as u64,
        ));
        ch.push(c(
            "octets_par_trame",
            db.checked_div(k.commitees).unwrap_or(0),
        ));
    }
    ch
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m2_enregistreur_debit_et_taille() {
    let mesure = "m2_enregistreur_debit_et_taille";
    let _g = garde(mesure);
    // (niveau, N, octets, répétitions)
    let mut plan: Vec<(Niveau, u64, usize, usize)> = Vec::new();
    for niveau in [Niveau::Strict, Niveau::Telemetrie] {
        plan.push((niveau, echelle(10_000), 8, repetitions()));
        plan.push((niveau, echelle(100_000), 8, repetitions()));
        plan.push((niveau, echelle(100_000), 0, repetitions()));
        if niveau == Niveau::Strict {
            plan.push((niveau, echelle(1_000_000), 8, 1));
        }
    }
    let mut chauffes: Vec<Niveau> = Vec::new();
    for (niveau, n, octets, reps) in plan {
        if !chauffes.contains(&niveau) {
            // Échauffement, une fois par niveau, non compté.
            chauffes.push(niveau);
            if borne(point_journal(niveau, echelle(10_000), 8, "m2-chauffe"))
                .await
                .is_none()
            {
                effacer(&dossier("m2-chauffe"));
            }
        }
        for rep in 0..reps {
            match borne(point_journal(niveau, n, octets, "m2")).await {
                Some(mut ch) => {
                    ch.insert(0, c("rep", rep));
                    ligne(mesure, &ch);
                }
                None => {
                    ligne(
                        mesure,
                        &[
                            c("niveau", niveau.texte()),
                            c("n", n),
                            c("octets_utiles", octets),
                            c("rep", rep),
                            c("etat", "non_terminee"),
                        ],
                    );
                    effacer(&dossier("m2"));
                }
            }
        }
    }
}

const DELAI_ARRET_M6: Duration = Duration::from_secs(10); // entrée de mesure (Q-43)
const REPOS_M6: Duration = Duration::from_secs(1); // entrée de mesure (Q-43)

/// Un point de l'arrêt sur signal : `n` trames de 8 octets, puis le signal, aussitôt (`repos` nul) ou après `repos`.
async fn point_arret(
    niveau: Niveau,
    n: u64,
    repos: Duration,
    etiquette: &str,
) -> Vec<(&'static str, String)> {
    let dos = dossier(etiquette);
    let Montage {
        fabric,
        bus,
        horloge,
        ..
    } = montage(FRAIN_ENREGISTREUR).await;
    let (politique, capacite) = match niveau {
        Niveau::Strict => (Politique::Strict, 1_024),
        Niveau::Telemetrie => (Politique::Telemetrie, 65_536),
    };
    let abo = fabric
        .abonner(bus, 2, &[], &[], politique, capacite, false)
        .await
        .expect("abonnement");
    let (signal, recu) = oneshot::channel::<()>();
    let (ouverte, capture_ouverte) = oneshot::channel::<()>();
    let capture = tokio::spawn(enregistrer_bus(
        dos.join("mesure.db"),
        "mesure",
        ReglagesCapture {
            niveau,
            tentatives: 1,
            retention: None,
        },
        horloge,
        abo,
        async move {
            // `arret` n'est sondé qu'une fois la capture ouverte (JRN-23) : son premier sondage le dit.
            let _ = ouverte.send(());
            let _ = recu.await;
        },
        DELAI_ARRET_M6,
    ));
    // Base créée et session ouverte avant la première émission : `arret_ns` ne paie pas l'ouverture.
    // Ouverture en échec : `arret` est lâché sans sondage, l'attente rend la main, le bilan dit l'erreur.
    let _ = capture_ouverte.await;
    let emetteur = fabric.emetteur(bus, 1).expect("émetteur");
    let donnees = vec![0xA5u8; 8];
    let trame = CanFrame::new(0x100, false, &donnees).expect("trame");
    let (mut acceptees, mut refusees) = (0u64, 0u64);
    for _ in 0..n {
        match emetteur.emettre(trame, ECHEANCE_EMISSION_M2).await {
            Ok(()) => acceptees += 1,
            Err(_) => refusees += 1,
        }
    }
    if !repos.is_zero() {
        sleep(repos).await;
    }
    let t0 = Instant::now();
    let _ = signal.send(());
    let bilan = capture.await.expect("tâche de capture");
    let t1 = Instant::now();
    drop(emetteur);
    fabric.arreter().await;
    let (db, wal, shm) = tailles(&dos);
    effacer(&dos);
    let mut ch = vec![
        c("niveau", niveau.texte()),
        c("cas", if repos.is_zero() { "charge" } else { "repos" }),
        c("n", n),
        c("octets_utiles", 8),
        c("emises_acceptees", acceptees),
        c("emissions_refusees", refusees),
        c("repos_ns", repos.as_nanos()),
        c("delai_arret_ns", DELAI_ARRET_M6.as_nanos()),
        c("arret_ns", (t1 - t0).as_nanos()),
    ];
    let (etat, compteurs, trous): (String, Option<Compteurs>, u64) = match bilan {
        Ok(b) => (b.etat.texte().to_string(), Some(b.compteurs), b.trous),
        Err(journal::ErreurCapture::Perte { cause, bilan }) => (
            format!("perte:{}", cause.texte()),
            Some(bilan.compteurs),
            bilan.trous,
        ),
        Err(e) => (format!("erreur:{e}"), None, 0),
    };
    ch.push(c("etat_session", etat));
    if let Some(k) = compteurs {
        ch.push(c("observees", k.observees));
        ch.push(c("commitees", k.commitees));
        ch.push(c("perdues", k.perdues));
        ch.push(c(
            "observees_egal_commitees_plus_perdues",
            k.observees == k.commitees + k.perdues,
        ));
        ch.push(c("trous", trous));
        ch.push(c("restees_en_file", acceptees.saturating_sub(k.observees)));
    }
    ch.push(c("taille_db_octets", db));
    ch.push(c("wal_present", wal.is_some()));
    ch.push(c("shm_present", shm));
    ch
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m6_enregistreur_arret_sur_signal() {
    let mesure = "m6_enregistreur_arret_sur_signal";
    let _g = garde(mesure);
    let repos_m6 = if reduit() {
        Duration::from_millis(200)
    } else {
        REPOS_M6
    };
    for niveau in [Niveau::Strict, Niveau::Telemetrie] {
        // Échauffement, une fois par niveau, non compté.
        if borne(point_arret(
            niveau,
            echelle(10_000),
            Duration::ZERO,
            "m6-chauffe",
        ))
        .await
        .is_none()
        {
            effacer(&dossier("m6-chauffe"));
        }
        for n in [echelle(10_000), echelle(100_000)] {
            for repos in [Duration::ZERO, repos_m6] {
                for rep in 0..repetitions() {
                    match borne(point_arret(niveau, n, repos, "m6")).await {
                        Some(mut ch) => {
                            ch.insert(0, c("rep", rep));
                            ligne(mesure, &ch);
                        }
                        None => {
                            ligne(
                                mesure,
                                &[
                                    c("niveau", niveau.texte()),
                                    c("cas", if repos.is_zero() { "charge" } else { "repos" }),
                                    c("n", n),
                                    c("rep", rep),
                                    c("etat", "non_terminee"),
                                ],
                            );
                            effacer(&dossier("m6"));
                        }
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// M3 — lien
// ---------------------------------------------------------------------------------------------

async fn lien_aller_simple(taille: usize, capacite: usize, n: u64) -> Vec<(&'static str, String)> {
    let (mut a, mut b) = lien_memoire(ReglagesLien {
        taille_max: 448,
        capacite,
    })
    .expect("lien");
    let debut = Instant::now();
    let emet = tokio::spawn(async move {
        let mut m = vec![0u8; taille];
        let (mut ok, mut echecs) = (0u64, 0u64);
        for _ in 0..n {
            m[..8].copy_from_slice(&ns().to_le_bytes());
            match a.envoyer(&m, ECHEANCE_LIEN).await {
                Ok(()) => ok += 1,
                Err(_) => {
                    echecs += 1;
                    break;
                }
            }
        }
        (ok, echecs, a)
    });
    let recoit = tokio::spawn(async move {
        let mut lat = Vec::with_capacity(usize::try_from(n).unwrap_or(0));
        while (lat.len() as u64) < n {
            match b.recevoir(ECHEANCE_LIEN).await {
                Ok(m) => lat.push(ns().saturating_sub(lire_ns(&m))),
                Err(_) => break,
            }
        }
        (lat, Instant::now(), b)
    });
    let (ok, echecs, a) = emet.await.expect("émetteur");
    let (mut lat, fin, b) = recoit.await.expect("récepteur");
    let s = (fin - debut).as_secs_f64();
    let recus = lat.len() as u64;
    let mut ch = vec![
        c("forme", "aller_simple"),
        c("taille_octets", taille),
        c("capacite", capacite),
        c("n_offerts", n),
        c("envoyes", ok),
        c("echecs_envoi", echecs),
        c("recus", recus),
        c("messages_par_s", (recus as f64 / s) as u64),
        c("octets_par_s", ((recus * taille as u64) as f64 / s) as u64),
        c("duree_ns", (fin - debut).as_nanos()),
        c("a_envoyes", a.compteurs().envoyes),
        c("a_files_pleines", a.compteurs().files_pleines),
        c("b_recus", b.compteurs().recus),
    ];
    ch.extend(champs_centiles(LAT, &mut lat));
    ch
}

async fn lien_aller_retour(taille: usize, capacite: usize, n: u64) -> Vec<(&'static str, String)> {
    let (mut a, mut b) = lien_memoire(ReglagesLien {
        taille_max: 448,
        capacite,
    })
    .expect("lien");
    let renvoi = tokio::spawn(async move {
        while let Ok(m) = b.recevoir(ECHEANCE_LIEN).await {
            if b.envoyer(&m, ECHEANCE_LIEN).await.is_err() {
                break;
            }
        }
        b
    });
    let m = vec![0u8; taille];
    let mut durees = Vec::with_capacity(usize::try_from(n).unwrap_or(0));
    let debut = Instant::now();
    for _ in 0..n {
        let t = ns();
        if a.envoyer(&m, ECHEANCE_LIEN).await.is_err() || a.recevoir(ECHEANCE_LIEN).await.is_err() {
            break;
        }
        durees.push(ns().saturating_sub(t));
    }
    let total = debut.elapsed();
    let (ca, cb) = (a.compteurs(), {
        // Fermer `a` fait finir `b` (Ferme), qui rend son extrémité.
        drop(a);
        renvoi.await.expect("renvoi").compteurs()
    });
    let echanges = durees.len() as u64;
    let s = total.as_secs_f64();
    let mut ch = vec![
        c("forme", "aller_retour"),
        c("taille_octets", taille),
        c("capacite", capacite),
        c("n_offerts", n),
        c("echanges", echanges),
        c("echanges_par_s", (echanges as f64 / s) as u64),
        c("messages_par_s", (2.0 * echanges as f64 / s) as u64),
        c(
            "octets_par_s",
            ((2 * echanges * taille as u64) as f64 / s) as u64,
        ),
        c("duree_ns", total.as_nanos()),
        c("a_envoyes", ca.envoyes),
        c("a_recus", ca.recus),
        c("b_envoyes", cb.envoyes),
        c("b_recus", cb.recus),
    ];
    ch.extend(champs_centiles(ECHANGE, &mut durees));
    ch
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m3_lien_memoire() {
    let mesure = "m3_lien_memoire";
    let _g = garde(mesure);
    for (forme, n) in [
        ("aller_simple", echelle(100_000)),
        ("aller_retour", echelle(10_000)),
    ] {
        for taille in [8usize, 64, 448] {
            for capacite in [1usize, 16] {
                let point = |n: u64| async move {
                    if forme == "aller_simple" {
                        lien_aller_simple(taille, capacite, n).await
                    } else {
                        lien_aller_retour(taille, capacite, n).await
                    }
                };
                let _ = borne(point(echelle(1_000))).await;
                for rep in 0..repetitions() {
                    match borne(point(n)).await {
                        Some(mut ch) => {
                            ch.insert(0, c("rep", rep));
                            ligne(mesure, &ch);
                        }
                        None => {
                            ligne(
                                mesure,
                                &[
                                    c("forme", forme),
                                    c("taille_octets", taille),
                                    c("capacite", capacite),
                                    c("rep", rep),
                                    c("etat", "non_terminee"),
                                ],
                            );
                            return;
                        }
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Genre {
    Echo(usize),
    Compter,
}

/// Ce que le demandeur de mesure rend au test.
struct Echanges {
    durees_ns: Vec<u64>,
    /// `ErreurRequete` : échéance, fermé, trop grand, droit, refusée, réponse invalide.
    echecs: [u64; 6],
    fausses: u64,
    total: Duration,
}

fn rang_echec(e: ErreurRequete) -> usize {
    match e {
        ErreurRequete::Echeance => 0,
        ErreurRequete::Ferme => 1,
        ErreurRequete::TropGrand => 2,
        ErreurRequete::DroitRefuse => 3,
        ErreurRequete::Refusee(_) => 4,
        ErreurRequete::ReponseInvalide => 5,
    }
}

/// Le demandeur de mesure : une fois le départ donné, `n` échanges l'un après l'autre.
fn demandeur_mesure(
    depart: watch::Receiver<bool>,
    genre: Genre,
    n: u64,
    sortie: mpsc::Sender<Echanges>,
) -> PointEntree {
    point_entree(move |ctx| {
        let mut depart = depart.clone();
        let sortie = sortie.clone();
        async move {
            let mut session = Session::nouvelle(ctx.lien(requete::ROLE_LIEN)?);
            ctx.pret();
            let corps: Vec<u8> = match genre {
                Genre::Echo(t) => (0..t).map(|i| (i % 251) as u8).collect(),
                Genre::Compter => Vec::new(),
            };
            let parti = tokio::select! {
                biased;
                () = ctx.arret() => false,
                r = depart.wait_for(|d| *d) => r.is_ok(),
            };
            if !parti {
                return Ok(Bilan {
                    complet: false,
                    resume: "arrêté avant le départ".to_string(),
                });
            }
            let mut res = Echanges {
                durees_ns: Vec::new(),
                echecs: [0; 6],
                fausses: 0,
                total: Duration::ZERO,
            };
            let debut = Instant::now();
            for _ in 0..n {
                let demande = match genre {
                    Genre::Echo(_) => Requete::Echo(&corps),
                    Genre::Compter => Requete::Compter,
                };
                let t = Instant::now();
                let r = tokio::select! {
                    biased;
                    () = ctx.arret() => {
                        return Ok(Bilan { complet: false, resume: "arrêté en cours de mesure".to_string() })
                    }
                    r = session.demander(demande, ECHEANCE_REQUETE) => r,
                };
                match (r, genre) {
                    (Ok(Reponse::Echo(v)), Genre::Echo(_)) if v == corps => {
                        res.durees_ns
                            .push(u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX));
                    }
                    (Ok(Reponse::Compte(_)), Genre::Compter) => {
                        res.durees_ns
                            .push(u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX));
                    }
                    (Ok(_), _) => res.fausses += 1,
                    (Err(e), _) => res.echecs[rang_echec(e)] += 1,
                }
            }
            res.total = debut.elapsed();
            let ok = res.durees_ns.len() as u64;
            let _ = sortie.send(res).await;
            Ok(Bilan {
                complet: ok == n,
                resume: format!("{ok} échanges réussis sur {n}"),
            })
        }
    })
}

fn module(
    instance: &str,
    manifeste: &'static Manifeste,
    liaisons: Vec<Liaison>,
    entree: PointEntree,
) -> ModuleALancer {
    ModuleALancer {
        inscription: Inscription {
            instance: instance.to_string(),
            manifeste,
            liaisons,
        },
        entree,
        config: vec![],
    }
}

fn liaison_pico(instance: &str, cote: Cote) -> ModuleALancer {
    module(
        instance,
        &liaison::MANIFESTE,
        vec![Liaison {
            role: liaison::ROLE_BUS,
            ressource: "mesure".to_string(),
        }],
        liaison::entree(ReglagesLiaison {
            cote,
            echeance_trame: ECHEANCE_TRAME,
            echeance_remise: ECHEANCE_REMISE,
            ecoute: ECOUTE,
        }),
    )
}

fn lien_pico(instance: &str) -> Liaison {
    Liaison {
        role: requete::ROLE_LIEN,
        ressource: format!("{instance}.{}", liaison::LIEN),
    }
}

/// Attend que `orchestre.suivi(instance)` existe puis que le module soit `EnMarche`.
async fn en_marche(orchestre: &Orchestre, instance: &str) -> bool {
    let sonde = async {
        loop {
            if let Some(s) = orchestre.suivi(instance) {
                return s;
            }
            sleep(PAS_SURVEILLANCE).await;
        }
    };
    match timeout(LIMITE_MISE_EN_MARCHE, sonde).await {
        Ok(s) => s.attendre(EtatModule::EnMarche).await,
        Err(_) => false,
    }
}

const MODULES_CHAINE: [&str; 4] = ["liaison-a", "liaison-b", "repondeur", "demandeur"];

/// La phase 1 de `main.rs` sans l'enregistreur : deux liaisons sur un bus, un répondeur, un demandeur de mesure.
async fn point_chaine(
    genre: Genre,
    n: u64,
) -> Option<(Echanges, Instantane, Vec<(String, CompteursModule, u32)>)> {
    let Montage { fabric, bus, .. } = montage(Duration::ZERO).await;
    let fabric = Arc::new(fabric);
    let (depart, depart_rx) = watch::channel(false);
    let (sortie, mut recu) = mpsc::channel::<Echanges>(1);
    let liens = ["liaison-a", "liaison-b"]
        .iter()
        .map(|i| LienAssemble {
            ressource: format!("{i}.{}", liaison::LIEN),
            genre: GenreLien::Memoire(liaison::REGLAGES_LIEN),
        })
        .collect();
    let plan = vec![
        liaison_pico("liaison-a", Cote::A),
        liaison_pico("liaison-b", Cote::B),
        module(
            "repondeur",
            &requete::MANIFESTE,
            vec![lien_pico("liaison-b")],
            requete::repondeur(ReglagesRepondeur {
                ecoute: ECOUTE,
                echeance_reponse: ECHEANCE_REPONSE,
            }),
        ),
        module(
            "demandeur",
            &requete::MANIFESTE,
            vec![lien_pico("liaison-a")],
            demandeur_mesure(depart_rx, genre, n, sortie),
        ),
    ];
    let o = Orchestre::demarrer(
        Ressources {
            fabric: Some(fabric.clone()),
            espaces: vec![],
            liens,
        },
        plan,
    )
    .expect("assemblage de la chaîne Pico");
    let mut tout_en_marche = true;
    for nom in MODULES_CHAINE {
        tout_en_marche &= en_marche(&o, nom).await;
    }
    let res = if tout_en_marche {
        depart.send_replace(true);
        recu.recv().await
    } else {
        None
    };
    let inst = fabric.instantane(bus).expect("instantané");
    let compteurs: Vec<CompteursModule> = MODULES_CHAINE
        .iter()
        .map(|nom| o.compteurs(nom).unwrap_or_default())
        .collect();
    let etats = o.arreter().await;
    if let Ok(f) = Arc::try_unwrap(fabric) {
        f.arreter().await;
    }
    let modules = etats
        .into_iter()
        .zip(compteurs)
        .map(|(e, k)| (e.instance, k, e.sante.map_or(0, |s| s.lancements)))
        .collect();
    res.map(|r| (r, inst, modules))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn m3_chaine_pico() {
    let mesure = "m3_chaine_pico";
    let _g = garde(mesure);
    let requetes = [
        ("echo_0", Genre::Echo(0), echelle(1_000)),
        ("echo_6", Genre::Echo(6), echelle(1_000)),
        ("echo_447", Genre::Echo(447), echelle(200)),
        ("compter", Genre::Compter, echelle(1_000)),
    ];
    for (nom, genre, n) in requetes {
        let _ = borne(point_chaine(genre, echelle(100))).await;
        for rep in 0..repetitions() {
            let Some(Some((mut r, inst, modules))) = borne(point_chaine(genre, n)).await else {
                ligne(
                    mesure,
                    &[
                        c("requete", nom),
                        c("n_offerts", n),
                        c("rep", rep),
                        c("etat", "non_terminee"),
                    ],
                );
                continue;
            };
            let ok = r.durees_ns.len() as u64;
            let mut ch = vec![
                c("requete", nom),
                c("n_offerts", n),
                c("rep", rep),
                c("echanges_reussis", ok),
                c("echanges_par_s", (ok as f64 / r.total.as_secs_f64()) as u64),
                c("duree_ns", r.total.as_nanos()),
                c("echec_echeance", r.echecs[0]),
                c("echec_ferme", r.echecs[1]),
                c("echec_trop_grand", r.echecs[2]),
                c("echec_droit", r.echecs[3]),
                c("echec_refusee", r.echecs[4]),
                c("echec_reponse_invalide", r.echecs[5]),
                c("reponses_fausses", r.fausses),
                c("bus_emises", inst.emises),
                c("bus_recues", inst.recues),
                c("bus_perdues", inst.perdues),
                c("bus_rejetees", inst.rejetees),
                c("bus_echeances", inst.echeances),
            ];
            ch.extend(champs_centiles(ECHANGE, &mut r.durees_ns));
            ligne(mesure, &ch);
            for (instance, k, lancements) in modules {
                let refus: u64 = [
                    k.file_entree,
                    k.sessions,
                    k.travaux,
                    k.relances,
                    k.disque_octets,
                ]
                .iter()
                .map(|b| b.refus)
                .sum();
                ligne(
                    "m3_chaine_pico_module",
                    &[
                        c("requete", nom),
                        c("rep", rep),
                        c("module", instance),
                        c("lancements", lancements),
                        c("refus_budget", refus),
                        c("refus_droits", k.refus_droits),
                        c("indisponibles", k.indisponibles),
                        c("file_entree_maximum", k.file_entree.maximum),
                        c("travaux_maximum", k.travaux.maximum),
                    ],
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// M4 — sessions du journal (D07A1-04)
// ---------------------------------------------------------------------------------------------

#[test]
#[ignore]
fn m4_derniere_session_selon_le_nombre_de_sessions() {
    let mesure = "m4_derniere_session_selon_le_nombre_de_sessions";
    let _g = garde(mesure);
    let dos = dossier("m4");
    let chemin = dos.join("m4.db");
    let mut j = Journal::ouvrir(&chemin).expect("base");
    let (mut creees, mut creation) = (0u64, Duration::ZERO);
    'tailles: for s in [1u64, 10, 100, 1_000, 10_000] {
        let t = Instant::now();
        let cible = if reduit() { s.min(100) } else { s };
        while creees < cible {
            if creation + t.elapsed() > LIMITE_MESURE {
                ligne(
                    mesure,
                    &[
                        c("sessions_visees", s),
                        c("sessions_creees", creees),
                        c("etat", "non_terminee"),
                    ],
                );
                break 'tailles;
            }
            let id = j
                .ouvrir_session("flux", Niveau::Telemetrie, creees as i64)
                .expect("ouvrir_session");
            j.clore_session(
                id,
                EtatSession::Close,
                creees as i64 + 1,
                Compteurs {
                    observees: 0,
                    commitees: 0,
                    perdues: 0,
                },
            )
            .expect("clore_session");
            creees += 1;
        }
        creation += t.elapsed();
        let (mut derniere, mut toutes) = (Vec::new(), Vec::new());
        for _ in 0..100 {
            let t = Instant::now();
            let d = j.derniere_session("flux").expect("derniere_session");
            derniere.push(u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX));
            assert_eq!(d.map(|x| x.id), Some(creees as i64));
            let t = Instant::now();
            let v = j.sessions("flux").expect("sessions");
            toutes.push(u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX));
            assert_eq!(v.len() as u64, creees);
        }
        let (d, v) = (
            centiles(&mut derniere).expect("100 appels"),
            centiles(&mut toutes).expect("100 appels"),
        );
        let (db, wal, shm) = tailles(&dos);
        ligne(
            mesure,
            &[
                c("sessions", creees),
                c("creation_cumulee_ns", creation.as_nanos()),
                c("derniere_session_p50_ns", d.p50),
                c("derniere_session_max_ns", d.max),
                c("sessions_p50_ns", v.p50),
                c("sessions_max_ns", v.max),
                c("taille_db_octets", db),
                c("wal_present", wal.is_some()),
                c("taille_wal_octets", wal.unwrap_or(0)),
                c("shm_present", shm),
            ],
        );
    }
    drop(j);
    // Base close : le `-wal` est replié dans le `.db`, dont la taille est alors l'espace occupé.
    let (db, wal, shm) = tailles(&dos);
    ligne(
        mesure,
        &[
            c("sessions", creees),
            c("base_close", true),
            c("taille_db_octets", db),
            c("wal_present", wal.is_some()),
            c("taille_wal_octets", wal.unwrap_or(0)),
            c("shm_present", shm),
        ],
    );
    effacer(&dos);
}

// ---------------------------------------------------------------------------------------------
// M5 — registre (D02-05)
// ---------------------------------------------------------------------------------------------

/// `n` modules en chaîne, chacun dépend du précédent ; `inverse` : inscrits du dernier au premier.
/// `Box::leak` : essais seulement.
fn chaine(n: usize, inverse: bool) -> Assemblage {
    let ids: Vec<&'static str> = (0..n)
        .map(|i| &*Box::leak(format!("m{i}").into_boxed_str()))
        .collect();
    let v = Version::new(0, 1, 0);
    let mut inscriptions: Vec<Inscription> = (0..n)
        .map(|i| {
            let dependances: &'static [Dependance] = if i == 0 {
                &[]
            } else {
                Box::leak(Box::new([Dependance {
                    id: ids[i - 1],
                    version_min: v,
                    optionnelle: false,
                }]))
            };
            let manifeste: &'static Manifeste = Box::leak(Box::new(Manifeste {
                id: ids[i],
                version: v,
                api: fluxrust_runtime::API,
                besoins: &[],
                dependances,
                fournit: &[],
                budgets: Budgets {
                    file_entree: 0,
                    sessions: 0,
                    travaux: 0,
                    relances: 1,
                    fenetre_relances: Duration::from_secs(1),
                    disque_octets: 0,
                },
                delai_arret: Duration::from_secs(1),
                delai_demarrage: Duration::from_secs(1),
                battement_max: None,
            }));
            Inscription {
                instance: format!("i{i}"),
                manifeste,
                liaisons: vec![],
            }
        })
        .collect();
    if inverse {
        inscriptions.reverse();
    }
    Assemblage {
        bus: vec![],
        espaces: vec![],
        inscriptions,
    }
}

#[test]
#[ignore]
fn m5_registre_duree_selon_la_profondeur() {
    let mesure = "m5_registre_duree_selon_la_profondeur";
    let _g = garde(mesure);
    for n in [10usize, 100, 1_000] {
        for (ordre, inverse) in [("chaine", false), ("inverse", true)] {
            let a = chaine(n, inverse);
            let (mut durees, mut resultat) = (Vec::new(), String::new());
            for _ in 0..5 {
                let t = Instant::now();
                let r = verifier(&a);
                durees.push(u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX));
                resultat = match r {
                    Ok(_) => "ok".to_string(),
                    Err(e) => format!("erreur:{e:?}"),
                };
            }
            let k = centiles(&mut durees).expect("5 appels");
            ligne(
                mesure,
                &[
                    c("modules", n),
                    c("ordre", ordre),
                    c("verifier_p50_ns", k.p50),
                    c("verifier_max_ns", k.max),
                    c("resultat", resultat),
                ],
            );
        }
    }
}

/// Lancé seul (`--exact`) : il dure plus de 30 s. Depuis D-11b, le parcours est itératif : l'essai
/// finit sur `etat=limite_de_temps` (le fil de mesure reste détaché jusqu'à la fin du processus).
/// Ordre inverse : c'est lui qui descend en profondeur.
#[test]
#[ignore]
fn m5_registre_profondeur_limite() {
    let _g = garde("m5_registre_profondeur_limite");
    let mut n = 1_000usize;
    while n <= 1_048_576 {
        ligne("m5_profondeur", &[c("tentee", n)]);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                let a = chaine(n, true);
                let t = Instant::now();
                let r = verifier(&a);
                let _ = tx.send((t.elapsed(), r.is_ok()));
            })
            .expect("fil de mesure");
        match rx.recv_timeout(Duration::from_secs(30)) {
            Ok((d, ok)) => ligne(
                "m5_profondeur",
                &[
                    c("reussie", n),
                    c("duree_ns", d.as_nanos()),
                    c("resultat_ok", ok),
                ],
            ),
            Err(_) => {
                ligne(
                    "m5_profondeur",
                    &[c("tentee", n), c("etat", "limite_de_temps")],
                );
                return;
            }
        }
        n *= 2;
    }
    ligne(
        "m5_profondeur",
        &[c("etat", "borne_atteinte_sans_debordement")],
    );
}
