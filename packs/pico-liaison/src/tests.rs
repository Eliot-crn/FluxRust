//! Essais du pack : le codec, puis la liaison sur le banc du harnais (horloge simulée, aucune attente réelle).
//! Les valeurs chiffrées sont des données d'essai, pas des cibles (Q-43).
//! Un passage sur le banc ne prouve rien sur du matériel.

use super::*;
use fluxrust_core::CanDriver;
use fluxrust_runtime::harnais::{
    ecarts_de_conformite, module_essai, Banc, BusEssai, PlanEssai, RapportBanc,
};
use fluxrust_runtime::{
    verifier, Assemblage, ConfigBus, EtatModule, Fabric, GenreLien, Horloge, Inscription, Liaison,
    LienAssemble, ModuleALancer, Orchestre, ReglagesRelance, ReglagesVirtuels, ReseauVirtuel,
    Ressources, Suivi,
};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::sleep;

const SEC: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);
const ECHEANCE_REMISE: Duration = Duration::from_millis(500);

// ---------------------------------------------------------------- codec

fn t(id: u32, octets: &[u8]) -> CanFrame {
    CanFrame::new(id, false, octets).unwrap()
}

fn motif(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

/// Passe des trames dans une machine neuve ; rend les messages remis et les abandons.
fn jouer(rea: &mut Reassemblage, trames: &[CanFrame]) -> (Vec<Vec<u8>>, Vec<Abandon>) {
    let (mut messages, mut abandons) = (vec![], vec![]);
    for tr in trames {
        let e = rea.trame(tr);
        abandons.extend(e.abandon);
        messages.extend(e.message);
        assert!(rea.tampon.len() <= TAILLE_MAX);
    }
    (messages, abandons)
}

#[test]
fn message_vide_tient_en_une_trame_d_un_octet() {
    let v = decouper(ID_A_VERS_B, &[]).unwrap();
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].data(), &[0xC0]);
}

#[test]
fn sept_octets_une_trame_huit_octets_deux_trames() {
    let m = motif(8);
    let v = decouper(ID_A_VERS_B, &m[..7]).unwrap();
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].data()[0], 0xC0);
    assert_eq!(&v[0].data()[1..], &m[..7]);
    let v = decouper(ID_A_VERS_B, &m).unwrap();
    assert_eq!(v.len(), 2);
    assert_eq!((v[0].data()[0], v[0].data().len()), (0x80, 8));
    assert_eq!((v[1].data()[0], v[1].data().len()), (0x41, 2));
    assert_eq!(v[1].data()[1], m[7]);
}

#[test]
fn message_de_448_octets_fait_64_trames() {
    let v = decouper(ID_B_VERS_A, &motif(448)).unwrap();
    assert_eq!(v.len(), 64);
    assert_eq!(v[63].data()[0], 0x7F);
    for tr in &v {
        assert!(tr.data().len() <= 8 && !tr.is_fd() && !tr.is_remote() && !tr.is_extended());
        assert_eq!(tr.id(), ID_B_VERS_A);
    }
    // Aucun bourrage : toutes pleines.
    assert!(v.iter().all(|tr| tr.data().len() == 8));
    // Au-delà de 448 : jamais découpé.
    assert!(decouper(ID_A_VERS_B, &motif(449)).is_err());
}

#[test]
fn decoupage_puis_reassemblage_rend_le_message() {
    for n in [0, 1, 6, 7, 8, 13, 14, 15, 447, 448] {
        let m = motif(n);
        let mut rea = Reassemblage::new();
        let (messages, abandons) = jouer(&mut rea, &decouper(ID_A_VERS_B, &m).unwrap());
        assert_eq!(messages, vec![m], "longueur {n}");
        assert!(abandons.is_empty());
        assert_eq!(rea.etat, Etat::Repos);
    }
}

#[test]
fn numero_inattendu_abandonne() {
    let f = decouper(ID_A_VERS_B, &motif(28)).unwrap();
    let mut rea = Reassemblage::new();
    // Le fragment 1 est sauté ; les suites suivantes sont ignorées sans second abandon.
    let (m, a) = jouer(&mut rea, &[f[0], f[2], f[3]]);
    assert!(m.is_empty());
    assert_eq!(a, vec![Abandon::NumeroInattendu]);
    assert_eq!(rea.etat, Etat::Rejet);
}

#[test]
fn suite_sans_debut_est_tracee_une_seule_fois() {
    let f = decouper(ID_A_VERS_B, &motif(28)).unwrap();
    let mut rea = Reassemblage::new();
    let (m, a) = jouer(&mut rea, &[f[1], f[2], f[3]]);
    assert!(m.is_empty());
    assert_eq!(a, vec![Abandon::SansDebut]);
}

#[test]
fn nouveau_debut_remplace_le_message_ouvert() {
    let long = decouper(ID_A_VERS_B, &motif(28)).unwrap();
    let court = motif(5);
    let mut rea = Reassemblage::new();
    let (m, a) = jouer(&mut rea, &[long[0], long[1]]);
    assert!((m.is_empty(), a.is_empty()) == (true, true));
    let e = rea.trame(&decouper(ID_A_VERS_B, &court).unwrap()[0]);
    assert_eq!(e.abandon, Some(Abandon::Remplace));
    assert_eq!(e.message, Some(court));
}

#[test]
fn fragment_63_sans_fin_abandonne() {
    let mut rea = Reassemblage::new();
    let mut abandons = vec![];
    for k in 0u8..64 {
        let entete = if k == 0 { BIT_DEBUT } else { k };
        let e = rea.trame(&t(ID_A_VERS_B, &[entete, 1, 2, 3, 4, 5, 6, 7]));
        assert!(e.message.is_none());
        abandons.extend(e.abandon);
        assert!(rea.tampon.len() <= TAILLE_MAX);
    }
    assert_eq!(abandons, vec![Abandon::TropLong]);
    assert_eq!(rea.etat, Etat::Rejet);
}

#[test]
fn debut_au_numero_non_nul_et_trame_vide_abandonnent() {
    let mut rea = Reassemblage::new();
    assert_eq!(
        rea.trame(&t(ID_A_VERS_B, &[BIT_DEBUT | 5, 1])).abandon,
        Some(Abandon::NumeroInattendu)
    );
    let mut rea = Reassemblage::new();
    assert_eq!(
        rea.trame(&t(ID_A_VERS_B, &[])).abandon,
        Some(Abandon::TrameInvalide)
    );
    // Trames FD et distante : mêmes causes, sans panique.
    let fd = CanFrame::new_fd(ID_A_VERS_B, false, &[0xC0; 12], false, false).unwrap();
    let mut rea = Reassemblage::new();
    assert_eq!(rea.trame(&fd).abandon, Some(Abandon::TrameInvalide));
    let rtr = CanFrame::new_remote(ID_A_VERS_B, false, 3).unwrap();
    let mut rea = Reassemblage::new();
    assert_eq!(rea.trame(&rtr).abandon, Some(Abandon::TrameInvalide));
    // Une trame non finale de moins de 7 octets est acceptée.
    let mut rea = Reassemblage::new();
    let (m, a) = jouer(
        &mut rea,
        &[
            t(ID_A_VERS_B, &[BIT_DEBUT, 1]),
            t(ID_A_VERS_B, &[BIT_FIN | 1, 2]),
        ],
    );
    assert_eq!((m, a), (vec![vec![1, 2]], vec![]));
}

#[test]
fn trame_dupliquee_abandonne() {
    let f = decouper(ID_A_VERS_B, &motif(28)).unwrap();
    let mut rea = Reassemblage::new();
    let (m, a) = jouer(&mut rea, &[f[0], f[1], f[1]]);
    assert!(m.is_empty());
    assert_eq!(a, vec![Abandon::NumeroInattendu]);
}

/// Limite de B8, non fermée : sans identifiant de message, un message d'une seule trame dupliqué par le
/// bus est remis deux fois.
#[test]
fn message_d_une_trame_duplique_est_remis_deux_fois() {
    let f = decouper(ID_A_VERS_B, &[9, 8, 7]).unwrap();
    let mut rea = Reassemblage::new();
    let (m, a) = jouer(&mut rea, &[f[0], f[0]]);
    assert_eq!(m, vec![vec![9, 8, 7], vec![9, 8, 7]]);
    assert!(a.is_empty());
}

/// Limite de B8, non fermée : X0 X1 [X2 perdu] [Y0 perdu] [Y1 perdu] Y2 remet un message mêlé.
#[test]
fn pertes_a_cheval_peuvent_meler_deux_messages() {
    let x = decouper(ID_A_VERS_B, &motif(21)).unwrap();
    let y_octets: Vec<u8> = motif(21).iter().map(|o| o ^ 0xFF).collect();
    let y = decouper(ID_A_VERS_B, &y_octets).unwrap();
    let mut rea = Reassemblage::new();
    let (m, a) = jouer(&mut rea, &[x[0], x[1], y[2]]);
    assert!(a.is_empty());
    assert_eq!(m.len(), 1);
    let mut attendu = motif(21)[..14].to_vec();
    attendu.extend_from_slice(&y_octets[14..]);
    assert_eq!(m[0], attendu);
    assert_ne!(m[0], motif(21));
    assert_ne!(m[0], y_octets);
    assert!(m[0].len() <= TAILLE_MAX);
}

#[test]
fn apres_un_abandon_le_message_suivant_passe() {
    let f = decouper(ID_A_VERS_B, &motif(28)).unwrap();
    let suivant = motif(30);
    let mut rea = Reassemblage::new();
    let mut flux = vec![f[0], f[2]];
    flux.extend(decouper(ID_A_VERS_B, &suivant).unwrap());
    let (m, a) = jouer(&mut rea, &flux);
    assert_eq!(a, vec![Abandon::NumeroInattendu]);
    assert_eq!(m, vec![suivant]);
}

#[test]
fn perte_signalee_abandonne_le_message_ouvert() {
    let f = decouper(ID_A_VERS_B, &motif(28)).unwrap();
    let mut rea = Reassemblage::new();
    rea.trame(&f[0]);
    assert_eq!(rea.perte().abandon, Some(Abandon::Perte));
    // Les suites sont ignorées, une perte sans message ouvert ne dit rien.
    assert_eq!(rea.trame(&f[1]), Effet::default());
    assert_eq!(rea.perte(), Effet::default());
    assert_eq!(Reassemblage::new().perte(), Effet::default());
}

#[test]
fn identifiants_dans_la_plage_de_la_demo() {
    assert_ne!(ID_A_VERS_B, ID_B_VERS_A);
    for id in [ID_A_VERS_B, ID_B_VERS_A] {
        assert!((0x600..=0x60F).contains(&id));
    }
    assert_eq!(
        Cote::A.identifiant_reception(),
        Cote::B.identifiant_emission()
    );
}

// ---------------------------------------------------------------- banc

/// Consommateur d'essai : un lien en lecture et en écriture, rôle `lien`.
static CONSO: Manifeste = Manifeste {
    id: "conso-essai",
    version: Version::new(0, 1, 0),
    api: API,
    besoins: &[
        Besoin {
            capacite: "flux.abonner",
            role: "lien",
        },
        Besoin {
            capacite: "flux.publier",
            role: "lien",
        },
    ],
    dependances: &[],
    fournit: &[],
    budgets: Budgets {
        file_entree: 1,
        sessions: 1,
        travaux: 1,
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 0,
    },
    delai_arret: Duration::from_secs(5),
    delai_demarrage: Duration::from_secs(1),
    battement_max: None,
};

enum Ordre {
    Envoyer(Vec<u8>),
    Recevoir(Duration),
    Taille,
    Echouer,
    Paniquer,
}

#[derive(Debug, PartialEq, Eq)]
enum Retour {
    Envoi(Result<(), ErreurTransport>),
    Recu(Result<Vec<u8>, ErreurTransport>),
    Taille(usize),
}

/// Ce que le test tient pour piloter un consommateur par des canaux bornés.
struct Pilote {
    ordres: mpsc::Sender<Ordre>,
    retours: mpsc::Receiver<Retour>,
}

impl Pilote {
    async fn demander(&mut self, o: Ordre) -> Retour {
        self.ordres.send(o).await.unwrap();
        self.retours.recv().await.unwrap()
    }
    async fn envoyer(&mut self, m: &[u8]) -> Result<(), ErreurTransport> {
        match self.demander(Ordre::Envoyer(m.to_vec())).await {
            Retour::Envoi(r) => r,
            autre => panic!("retour inattendu : {autre:?}"),
        }
    }
    async fn recevoir(&mut self, d: Duration) -> Result<Vec<u8>, ErreurTransport> {
        match self.demander(Ordre::Recevoir(d)).await {
            Retour::Recu(r) => r,
            autre => panic!("retour inattendu : {autre:?}"),
        }
    }
}

fn bilan_vide() -> Bilan {
    Bilan {
        complet: true,
        resume: String::new(),
    }
}

fn consommateur() -> (PointEntree, Pilote) {
    let (otx, orx) = mpsc::channel(4);
    let (rtx, rrx) = mpsc::channel(4);
    let orx = Arc::new(tokio::sync::Mutex::new(orx));
    let entree = point_entree(move |ctx| {
        let (orx, rtx) = (orx.clone(), rtx.clone());
        async move {
            let mut lien = ctx.lien("lien")?;
            ctx.pret();
            let mut orx = orx.lock().await;
            loop {
                tokio::select! {
                    biased;
                    () = ctx.arret() => break,
                    o = orx.recv() => match o {
                        None => break,
                        Some(Ordre::Envoyer(m)) => {
                            let r = lien.envoyer(&m, 5 * SEC).await;
                            rtx.send(Retour::Envoi(r)).await.ok();
                        }
                        Some(Ordre::Recevoir(d)) => {
                            let r = lien.recevoir(d).await;
                            rtx.send(Retour::Recu(r)).await.ok();
                        }
                        Some(Ordre::Taille) => {
                            rtx.send(Retour::Taille(lien.taille_max())).await.ok();
                        }
                        Some(Ordre::Echouer) => {
                            return Err(ErreurModule::Transitoire("échec d'essai".to_string()))
                        }
                        Some(Ordre::Paniquer) => panic!("panique d'essai"),
                    },
                }
            }
            Ok(bilan_vide())
        }
    });
    (
        entree,
        Pilote {
            ordres: otx,
            retours: rrx,
        },
    )
}

fn reglages(cote: Cote) -> ReglagesLiaison {
    ReglagesLiaison {
        cote,
        echeance_trame: SEC,
        echeance_remise: ECHEANCE_REMISE,
        ecoute: 100 * MS,
    }
}

struct Config {
    un_bus: bool,
    lien: ReglagesLien,
    reseau: ReglagesVirtuels,
    graine: u64,
    /// Consommateurs en plus sur `liaison-a.pico`.
    intrus: usize,
    manifeste: &'static Manifeste,
}

impl Config {
    fn standard() -> Self {
        Self {
            un_bus: false,
            lien: REGLAGES_LIEN,
            reseau: ReglagesVirtuels::neutres(64, false),
            graine: 1,
            intrus: 0,
            manifeste: &MANIFESTE,
        }
    }
}

struct Essai {
    banc: Banc,
    a: Pilote,
    b: Pilote,
}

/// Une liaison par côté, un consommateur par liaison. Deux bus reliés par un pont d'essai, ou un seul.
async fn monter(cfg: Config) -> Essai {
    let (ea, a) = consommateur();
    let (eb, b) = consommateur();
    let bus_b: &'static str = if cfg.un_bus { "a" } else { "b" };
    let mut bus = vec![BusEssai {
        reglages: cfg.reseau,
        ..BusEssai::neutre("a", cfg.graine)
    }];
    if !cfg.un_bus {
        bus.push(BusEssai {
            reglages: cfg.reseau,
            ..BusEssai::neutre("b", cfg.graine + 1)
        });
    }
    // Un manifeste sans besoin ne peut lier aucun rôle (le registre le refuse).
    let lie = |bus: &'static str| -> Vec<(&'static str, &str)> {
        if cfg.manifeste.besoins.is_empty() {
            vec![]
        } else {
            vec![(ROLE_BUS, bus)]
        }
    };
    let mut modules = vec![
        module_essai(
            "liaison-a",
            cfg.manifeste,
            &lie("a"),
            entree(reglages(Cote::A)),
        ),
        module_essai("conso-a", &CONSO, &[("lien", "liaison-a.pico")], ea),
        module_essai(
            "liaison-b",
            cfg.manifeste,
            &lie(bus_b),
            entree(reglages(Cote::B)),
        ),
        module_essai("conso-b", &CONSO, &[("lien", "liaison-b.pico")], eb),
    ];
    for i in 0..cfg.intrus {
        let inerte = point_entree(|ctx| async move {
            ctx.pret();
            ctx.arret().await;
            Ok(bilan_vide())
        });
        modules.push(module_essai(
            &format!("intrus-{i}"),
            &CONSO,
            &[("lien", "liaison-a.pico")],
            inerte,
        ));
    }
    let liens = ["liaison-a.pico", "liaison-b.pico"]
        .iter()
        .map(|r| LienAssemble {
            ressource: r.to_string(),
            genre: GenreLien::Memoire(cfg.lien),
        })
        .collect();
    let banc = Banc::monter(PlanEssai {
        bus,
        espaces: vec![],
        liens,
        modules,
    })
    .await
    .unwrap();
    if !cfg.un_bus {
        let (mut na, mut nb) = (banc.pair("a").unwrap(), banc.pair("b").unwrap());
        // Pont d'essai : ce qu'un bus voit passe sur l'autre, dans les deux sens.
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    r = na.recv() => match r {
                        Ok(f) => drop(nb.send(f).await),
                        Err(_) => sleep(10 * MS).await,
                    },
                    r = nb.recv() => match r {
                        Ok(f) => drop(na.send(f).await),
                        Err(_) => sleep(10 * MS).await,
                    },
                }
            }
        });
    }
    Essai { banc, a, b }
}

impl Essai {
    async fn tous_en_marche(&self) {
        for i in ["liaison-a", "conso-a", "liaison-b", "conso-b"] {
            assert!(
                self.banc.attendre(i, EtatModule::EnMarche, 10 * SEC).await,
                "{i}"
            );
        }
    }
    fn lancements(&self, instance: &str) -> u32 {
        self.banc.suivi(instance).unwrap().sante().lancements
    }
}

/// Un message de `de` vers `vers`, relu avec une échéance large (temps simulé).
async fn passer(de: &mut Pilote, vers: &mut Pilote, m: &[u8]) -> Result<Vec<u8>, ErreurTransport> {
    de.envoyer(m).await.unwrap();
    vers.recevoir(5 * SEC).await
}

/// Attend (temps simulé) que `instance` ait été lancée `n` fois et soit en marche.
async fn attendre_lancements(suivi: &Suivi, n: u32) {
    for _ in 0..600 {
        let s = suivi.sante();
        if s.lancements >= n && s.etat == EtatModule::EnMarche {
            return;
        }
        sleep(100 * MS).await;
    }
    panic!("pas de {n} lancements");
}

async fn traverse(un_bus: bool) {
    let mut e = monter(Config {
        un_bus,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    for n in [0, 1, 448] {
        let m = motif(n);
        assert_eq!(
            passer(&mut e.a, &mut e.b, &m).await,
            Ok(m.clone()),
            "A vers B, {n}"
        );
        assert_eq!(passer(&mut e.b, &mut e.a, &m).await, Ok(m), "B vers A, {n}");
    }
    let r = e.banc.demonter().await;
    for i in ["liaison-a", "liaison-b"] {
        assert!(ecarts_de_conformite(&r, i).is_empty(), "{i}");
    }
}

#[tokio::test(start_paused = true)]
async fn message_traverse_le_bus_dans_les_deux_sens() {
    traverse(false).await;
}

#[tokio::test(start_paused = true)]
async fn deux_cotes_sur_un_meme_bus() {
    traverse(true).await;
}

#[tokio::test(start_paused = true)]
async fn taille_max_du_lien_vaut_448_et_449_est_refuse() {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    assert_eq!(e.a.demander(Ordre::Taille).await, Retour::Taille(448));
    assert_eq!(
        e.a.envoyer(&motif(449)).await,
        Err(ErreurTransport::TropGrand)
    );
    sleep(SEC).await;
    assert_eq!(e.banc.instantane("a").unwrap().emises, 0);
    e.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn les_trames_portent_les_identifiants_de_la_demo() {
    let mut e = monter(Config {
        un_bus: true,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut pair = e.banc.pair("a").unwrap();
    passer(&mut e.a, &mut e.b, &[1, 2, 3]).await.unwrap();
    assert_eq!(pair.recv().await.unwrap().id(), 0x600);
    passer(&mut e.b, &mut e.a, &[1, 2, 3]).await.unwrap();
    assert_eq!(pair.recv().await.unwrap().id(), 0x601);
    e.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn trame_d_un_autre_identifiant_est_ignoree() {
    let mut e = monter(Config {
        un_bus: true,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut pair = e.banc.pair("a").unwrap();
    for id in [0x123, 0x602] {
        pair.send(t(id, &[0xC0])).await.unwrap();
    }
    assert_eq!(e.b.recevoir(SEC).await, Err(ErreurTransport::Echeance));
    assert_eq!(e.a.recevoir(SEC).await, Err(ErreurTransport::Echeance));
    let r = e.banc.demonter().await;
    assert!(ecarts_de_conformite(&r, "liaison-a").is_empty());
    assert!(ecarts_de_conformite(&r, "liaison-b").is_empty());
}

#[tokio::test(start_paused = true)]
async fn lien_mal_regle_arrete_la_liaison() {
    let e = monter(Config {
        lien: ReglagesLien {
            taille_max: 100,
            capacite: 1,
        },
        ..Config::standard()
    })
    .await;
    assert!(
        e.banc
            .attendre("liaison-a", EtatModule::Arrete, 10 * SEC)
            .await
    );
    sleep(10 * SEC).await;
    let s = e.banc.suivi("liaison-a").unwrap().sante();
    assert_eq!(s.lancements, 1);
    assert!(matches!(
        s.derniere_erreur,
        Some(ErreurModule::Configuration(_))
    ));
    e.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn deux_consommateurs_sont_refuses() {
    let e = monter(Config {
        intrus: 1,
        ..Config::standard()
    })
    .await;
    assert!(
        e.banc
            .attendre("liaison-a", EtatModule::Arrete, 10 * SEC)
            .await
    );
    sleep(10 * SEC).await;
    let s = e.banc.suivi("liaison-a").unwrap().sante();
    assert_eq!(s.lancements, 1);
    assert!(matches!(
        s.derniere_erreur,
        Some(ErreurModule::Configuration(_))
    ));
    e.banc.demonter().await;
}

/// Lit le second message `decalage` après son envoi ; vrai s'il est arrivé.
async fn second_message_arrive(lecture_apres: Duration) -> (bool, Bilan) {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    // Le premier message remplit la file du lien de B (capacité 1) : B ne lit pas.
    e.a.envoyer(&[1]).await.unwrap();
    sleep(10 * MS).await;
    e.a.envoyer(&[2]).await.unwrap();
    sleep(lecture_apres).await;
    assert_eq!(e.b.recevoir(50 * MS).await, Ok(vec![1]));
    let second = e.b.recevoir(50 * MS).await;
    // Le sens B vers A marche toujours.
    assert_eq!(passer(&mut e.b, &mut e.a, &[7]).await, Ok(vec![7]));
    let r = e.banc.demonter().await;
    let bilan = r
        .module("liaison-b")
        .unwrap()
        .etat
        .sante
        .as_ref()
        .unwrap()
        .bilan
        .clone()
        .unwrap();
    (second == Ok(vec![2]), bilan)
}

#[tokio::test(start_paused = true)]
async fn consommateur_lent_ne_bloque_pas_la_liaison() {
    // Un instant avant l'échéance de la remise, le message passe ; un instant après, il est jeté.
    // Le départ de la remise suit l'envoi de quelques instants simulés : marge d'une milliseconde de part et d'autre.
    let (avant, bilan) = second_message_arrive(ECHEANCE_REMISE - 2 * MS).await;
    assert!(avant);
    assert!(bilan.complet);
    let (apres, bilan) = second_message_arrive(ECHEANCE_REMISE + 2 * MS).await;
    assert!(!apres);
    assert!(!bilan.complet);
}

#[tokio::test(start_paused = true)]
async fn consommateur_relance_retrouve_son_lien() {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    assert_eq!(passer(&mut e.a, &mut e.b, &[1]).await, Ok(vec![1]));
    e.b.ordres.send(Ordre::Echouer).await.unwrap();
    attendre_lancements(&e.banc.suivi("conso-b").unwrap(), 2).await;
    assert_eq!(passer(&mut e.a, &mut e.b, &[2, 3]).await, Ok(vec![2, 3]));
    assert_eq!(e.lancements("liaison-b"), 1);
    e.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn bus_deconnecte_abandonne_puis_reprend() {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    e.banc.reseau("a").unwrap().deconnecter();
    sleep(SEC).await;
    assert_eq!(
        passer(&mut e.a, &mut e.b, &motif(20)).await,
        Err(ErreurTransport::Echeance)
    );
    e.banc.reseau("a").unwrap().reconnecter();
    sleep(10 * SEC).await;
    assert_eq!(passer(&mut e.a, &mut e.b, &motif(20)).await, Ok(motif(20)));
    let r = e.banc.demonter().await;
    // Un seul message abandonné (pas une trame de plus), puis un message émis.
    assert_eq!(
        bilan_de(&r, "liaison-a").resume,
        "1 émis, 0 remis, 0 abandons en réception, 1 jetés ou abandonnés"
    );
}

#[tokio::test(start_paused = true)]
async fn aucun_consommateur_est_refuse() {
    let seul = module_essai(
        "liaison-a",
        &MANIFESTE,
        &[(ROLE_BUS, "a")],
        entree(reglages(Cote::A)),
    );
    let banc = Banc::monter(PlanEssai {
        bus: vec![BusEssai::neutre("a", 1)],
        espaces: vec![],
        liens: vec![],
        modules: vec![seul],
    })
    .await
    .unwrap();
    assert!(
        banc.attendre("liaison-a", EtatModule::Arrete, 10 * SEC)
            .await
    );
    sleep(10 * SEC).await;
    let s = banc.suivi("liaison-a").unwrap().sante();
    assert_eq!(s.lancements, 1);
    assert!(matches!(
        s.derniere_erreur,
        Some(ErreurModule::Configuration(_))
    ));
    banc.demonter().await;
}

async fn courses(
    reseau: ReglagesVirtuels,
    graine: u64,
) -> (Vec<Result<Vec<u8>, ErreurTransport>>, u32) {
    let mut e = monter(Config {
        reseau,
        graine,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut rendus = vec![];
    for i in 0..20u8 {
        let m = vec![i; 30];
        e.a.envoyer(&m).await.unwrap();
        // Tout ce qui est remis tient dans un message : au plus 448 octets.
        let r = e.b.recevoir(SEC).await;
        if let Ok(v) = &r {
            assert!(v.len() <= TAILLE_MAX);
        }
        rendus.push(r);
    }
    let l = e.lancements("liaison-b");
    e.banc.demonter().await;
    (rendus, l)
}

#[tokio::test(start_paused = true)]
async fn perte_sur_le_bus_ne_fait_pas_tomber_la_liaison() {
    let perte = ReglagesVirtuels {
        perte_pm: 300,
        ..ReglagesVirtuels::neutres(64, false)
    };
    let mut e = monter(Config {
        reseau: perte,
        graine: 7,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut remis = 0;
    for i in 0..20u8 {
        e.a.envoyer(&[i; 30]).await.unwrap();
        if let Ok(v) = e.b.recevoir(SEC).await {
            assert!(v.len() <= TAILLE_MAX);
            remis += 1;
        }
    }
    assert!(remis < 20, "des messages auraient dû se perdre");
    assert_eq!(e.lancements("liaison-a"), 1);
    assert_eq!(e.lancements("liaison-b"), 1);
    assert_eq!(
        e.banc.suivi("liaison-b").unwrap().sante().etat,
        EtatModule::EnMarche
    );
    // Réglages neutres ensuite : un message passe.
    for n in ["a", "b"] {
        e.banc
            .reseau(n)
            .unwrap()
            .regler(ReglagesVirtuels::neutres(64, false))
            .unwrap();
    }
    assert_eq!(passer(&mut e.a, &mut e.b, &motif(40)).await, Ok(motif(40)));
    e.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn duplication_et_reordonnancement_meme_graine_meme_resultat() {
    let r = ReglagesVirtuels {
        duplication_pm: 200,
        reordonnancement_pm: 200,
        latence: 2 * MS,
        gigue: 3 * MS,
        ..ReglagesVirtuels::neutres(64, false)
    };
    let (un, l1) = courses(r, 11).await;
    let (deux, l2) = courses(r, 11).await;
    assert_eq!(un, deux);
    assert_eq!((l1, l2), (1, 1));
}

#[tokio::test(start_paused = true)]
async fn budgets_pris_puis_rendus() {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    assert_eq!(passer(&mut e.a, &mut e.b, &[1]).await, Ok(vec![1]));
    let c = e.banc.compteurs("liaison-a").unwrap();
    assert_eq!((c.sessions.courant, c.sessions.limite), (3, 3));
    assert_eq!((c.file_entree.courant, c.file_entree.limite), (65, 65));
    assert_eq!(
        (c.sessions.refus, c.file_entree.refus, c.travaux.refus),
        (0, 0, 0)
    );
    let r = e.banc.demonter().await;
    let c = r.module("liaison-a").unwrap().compteurs;
    assert_eq!(
        (c.sessions.courant, c.file_entree.courant, c.travaux.courant),
        (0, 0, 0)
    );
    assert!(ecarts_de_conformite(&r, "liaison-a").is_empty());
}

fn bilan_de(r: &RapportBanc, i: &str) -> Bilan {
    r.module(i)
        .unwrap()
        .etat
        .sante
        .as_ref()
        .unwrap()
        .bilan
        .clone()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn arret_rend_un_bilan_complet() {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    assert_eq!(
        passer(&mut e.a, &mut e.b, &motif(100)).await,
        Ok(motif(100))
    );
    let r = e.banc.demonter().await;
    for i in ["liaison-a", "liaison-b", "conso-a", "conso-b"] {
        assert!(ecarts_de_conformite(&r, i).is_empty(), "{i}");
    }
    let b = bilan_de(&r, "liaison-a");
    assert!(b.complet);
    assert_eq!(
        b.resume,
        "1 émis, 0 remis, 0 abandons en réception, 0 jetés ou abandonnés"
    );
    assert_eq!(
        bilan_de(&r, "liaison-b").resume,
        "0 émis, 1 remis, 0 abandons en réception, 0 jetés ou abandonnés"
    );
}

#[tokio::test(start_paused = true)]
async fn module_sans_droit_can_est_refuse() {
    // Fuite voulue, tests seulement : le banc exige un manifeste `'static`.
    let sans: &'static Manifeste = Box::leak(Box::new(Manifeste {
        besoins: &[],
        ..MANIFESTE
    }));
    let e = monter(Config {
        manifeste: sans,
        ..Config::standard()
    })
    .await;
    assert!(
        e.banc
            .attendre("liaison-a", EtatModule::Arrete, 10 * SEC)
            .await
    );
    sleep(10 * SEC).await;
    assert_eq!(e.lancements("liaison-a"), 1);
    assert_eq!(e.banc.instantane("a").unwrap().emises, 0);
    let r = e.banc.demonter().await;
    let m = r.module("liaison-a").unwrap();
    assert!(matches!(
        m.etat.sante.as_ref().unwrap().derniere_erreur,
        Some(ErreurModule::Configuration(_))
    ));
    assert_eq!(m.compteurs.refus_droits, 1);
}

#[tokio::test(start_paused = true)]
async fn panique_d_un_consommateur_ne_relance_pas_la_liaison() {
    let mut e = monter(Config::standard()).await;
    e.tous_en_marche().await;
    e.a.ordres.send(Ordre::Paniquer).await.unwrap();
    attendre_lancements(&e.banc.suivi("conso-a").unwrap(), 2).await;
    assert_eq!(e.lancements("liaison-a"), 1);
    assert_eq!(passer(&mut e.a, &mut e.b, &[4]).await, Ok(vec![4]));
    e.banc.demonter().await;
}

// ---- Bus relançable dont le backend panique sur une trame poison (modèle de D-07b2).

const POISON: u32 = 0x7FF;

/// Backend d'essai : un nœud virtuel, une trame poison qui fait paniquer `recv`, un délai par `send`.
struct Fragile(fluxrust_runtime::NoeudVirtuel, Duration);

impl CanDriver for Fragile {
    async fn open(&mut self, bus: &str) -> Result<(), fluxrust_core::DriverError> {
        self.0.open(bus).await
    }
    async fn send(&mut self, f: CanFrame) -> Result<(), fluxrust_core::DriverError> {
        sleep(self.1).await;
        self.0.send(f).await
    }
    async fn recv(&mut self) -> Result<CanFrame, fluxrust_core::DriverError> {
        let f = self.0.recv().await?;
        assert!(f.id() != POISON, "défaut simulé (poison)");
        Ok(f)
    }
    async fn close(&mut self) {
        self.0.close().await;
    }
}

/// Un bus relançable, `liaison-a` et son consommateur, tous montés à la main (sans le banc, qui ne sait
/// pas poser un backend d'essai). Rend aussi le pair du réseau.
async fn monter_fragile(
    delai_send: Duration,
) -> (
    Arc<Fabric>,
    Orchestre,
    Pilote,
    fluxrust_runtime::NoeudVirtuel,
) {
    let reseau = ReseauVirtuel::new("a", 1, ReglagesVirtuels::neutres(64, false)).unwrap();
    let mut fabric = Fabric::new(Horloge::avec_epoque(0));
    let r = reseau.clone();
    let config: ConfigBus = BusEssai::neutre("a", 1).config;
    fabric
        .ajouter_bus_relancable(
            config,
            ReglagesRelance {
                relances: 3,
                fenetre_relances: Duration::from_secs(3600),
            },
            move || Fragile(r.noeud(), delai_send),
        )
        .await
        .unwrap();
    let fabric = Arc::new(fabric);
    let (ea, a) = consommateur();
    let modules: Vec<ModuleALancer> = vec![
        module_essai(
            "liaison-a",
            &MANIFESTE,
            &[(ROLE_BUS, "a")],
            entree(reglages(Cote::A)),
        ),
        module_essai("conso-a", &CONSO, &[("lien", "liaison-a.pico")], ea),
    ];
    let orchestre = Orchestre::demarrer(
        Ressources {
            fabric: Some(fabric.clone()),
            espaces: vec![],
            liens: vec![LienAssemble {
                ressource: "liaison-a.pico".to_string(),
                genre: GenreLien::Memoire(REGLAGES_LIEN),
            }],
        },
        modules,
    )
    .unwrap();
    let pair = reseau.noeud();
    sleep(SEC).await;
    (fabric, orchestre, a, pair)
}

/// Le code ne distingue pas les variantes de `FinAbonnement` : `Panne` (D-07b2) est une fin comme une autre.
#[tokio::test(start_paused = true)]
async fn panique_du_bus_relance_la_liaison() {
    let (fabric, orchestre, mut a, mut pair) = monter_fragile(Duration::ZERO).await;
    let suivi = orchestre.suivi("liaison-a").unwrap();
    assert_eq!(suivi.sante().lancements, 1);
    pair.send(t(POISON, &[1])).await.unwrap();
    attendre_lancements(&suivi, 2).await;
    // Un relais relancé ferme l'extrémité de son consommateur : il doit se relancer pour en reprendre une.
    a.ordres.send(Ordre::Echouer).await.unwrap();
    attendre_lancements(&orchestre.suivi("conso-a").unwrap(), 2).await;
    a.envoyer(&[5, 6, 7]).await.unwrap();
    let trame = pair.recv().await.unwrap();
    assert_eq!(trame.id(), 0x600);
    assert_eq!(&trame.data()[1..], &[5, 6, 7]);
    orchestre.arreter().await;
    if let Ok(f) = Arc::try_unwrap(fabric) {
        f.arreter().await;
    }
}

/// Le bus met 100 ms par trame : un message de 64 trames durerait 6,4 s, plus que `delai_arret`.
/// L'arrêt est vu avant la trame suivante : le reste du message est abandonné, le bilan est rendu.
#[tokio::test(start_paused = true)]
async fn arret_pendant_une_emission_longue_abandonne_le_reste() {
    let (fabric, orchestre, mut a, _pair) = monter_fragile(100 * MS).await;
    a.envoyer(&motif(448)).await.unwrap();
    sleep(250 * MS).await;
    let debut = tokio::time::Instant::now();
    let etats = orchestre.arreter().await;
    assert!(
        debut.elapsed() < SEC,
        "arrêt trop lent : {:?}",
        debut.elapsed()
    );
    let sante = etats
        .iter()
        .find(|e| e.instance == "liaison-a")
        .and_then(|e| e.sante.as_ref())
        .unwrap();
    assert_eq!(sante.etat, EtatModule::Arrete);
    let bilan = sante.bilan.as_ref().unwrap();
    assert_eq!(
        bilan.resume,
        "0 émis, 0 remis, 0 abandons en réception, 1 jetés ou abandonnés"
    );
    assert!(!bilan.complet);
    if let Ok(f) = Arc::try_unwrap(fabric) {
        f.arreter().await;
    }
}

#[test]
fn manifeste_accepte_par_le_registre() {
    let ins =
        |instance: &str, manifeste: &'static Manifeste, role: &'static str, ressource: &str| {
            Inscription {
                instance: instance.to_string(),
                manifeste,
                liaisons: vec![Liaison {
                    role,
                    ressource: ressource.to_string(),
                }],
            }
        };
    let a = Assemblage {
        bus: vec!["a".to_string()],
        espaces: vec![],
        inscriptions: vec![
            ins("liaison-a", &MANIFESTE, ROLE_BUS, "a"),
            ins("conso-a", &CONSO, "lien", "liaison-a.pico"),
            ins("liaison-b", &MANIFESTE, ROLE_BUS, "a"),
            ins("conso-b", &CONSO, "lien", "liaison-b.pico"),
        ],
    };
    assert!(verifier(&a).is_ok());
}

// ---- Ajouts de la relecture (D08B-01, D08B-03).

async fn refus_des_reglages(r: ReglagesLiaison) {
    let seul = module_essai("liaison-a", &MANIFESTE, &[(ROLE_BUS, "a")], entree(r));
    let banc = Banc::monter(PlanEssai {
        bus: vec![BusEssai::neutre("a", 1)],
        espaces: vec![],
        liens: vec![],
        modules: vec![seul],
    })
    .await
    .unwrap();
    assert!(
        banc.attendre("liaison-a", EtatModule::Arrete, 10 * SEC)
            .await
    );
    let s = banc.suivi("liaison-a").unwrap().sante();
    assert_eq!(s.lancements, 1);
    match s.derniere_erreur {
        Some(ErreurModule::Configuration(texte)) => assert!(texte.contains("réglages")),
        autre => panic!("erreur inattendue : {autre:?}"),
    }
    // Refusé avant toute demande au bus.
    assert_eq!(banc.compteurs("liaison-a").unwrap().sessions.maximum, 0);
    banc.demonter().await;
}

/// Une écoute nulle ferait tourner la boucle sans rendre la main ; une échéance aussi longue que
/// `delai_arret` empêcherait de rendre le bilan.
#[tokio::test(start_paused = true)]
async fn reglages_hors_bornes_sont_refuses() {
    refus_des_reglages(ReglagesLiaison {
        ecoute: Duration::ZERO,
        ..reglages(Cote::A)
    })
    .await;
    refus_des_reglages(ReglagesLiaison {
        echeance_trame: MANIFESTE.delai_arret,
        ..reglages(Cote::A)
    })
    .await;
    refus_des_reglages(ReglagesLiaison {
        echeance_remise: MANIFESTE.delai_arret,
        ..reglages(Cote::A)
    })
    .await;
}

/// Même numéro en identifiant étendu : le filtre l'écarte, rien n'est remis, aucun abandon.
#[tokio::test(start_paused = true)]
async fn trame_etendue_du_meme_numero_est_ignoree() {
    let mut e = monter(Config {
        un_bus: true,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut pair = e.banc.pair("a").unwrap();
    let etendue = CanFrame::new(ID_B_VERS_A, true, &[0xC0, 9]).unwrap();
    pair.send(etendue).await.unwrap();
    assert_eq!(e.a.recevoir(SEC).await, Err(ErreurTransport::Echeance));
    let r = e.banc.demonter().await;
    assert!(bilan_de(&r, "liaison-a").complet);
}

/// Une suite sans début venue du pair : un abandon compté, le bilan n'est plus complet, le message
/// suivant passe.
#[tokio::test(start_paused = true)]
async fn abandon_en_reception_est_compte_au_bilan() {
    let mut e = monter(Config {
        un_bus: true,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut pair = e.banc.pair("a").unwrap();
    for octets in [&[0x05, 1, 2][..], &[0x06, 3], &[0xC0, 7]] {
        pair.send(t(ID_B_VERS_A, octets)).await.unwrap();
    }
    assert_eq!(e.a.recevoir(SEC).await, Ok(vec![7]));
    let r = e.banc.demonter().await;
    let b = bilan_de(&r, "liaison-a");
    assert!(!b.complet);
    assert_eq!(
        b.resume,
        "0 émis, 1 remis, 1 abandons en réception, 0 jetés ou abandonnés"
    );
}

/// Le pair émet plus vite que la liaison ne remet (le consommateur ne lit pas) : la file de 64 déborde en
/// pertes (télémétrie), la liaison n'est pas relancée et le message suivant passe.
#[tokio::test(start_paused = true)]
async fn inondation_du_pair_ne_relance_pas_la_liaison() {
    let mut e = monter(Config {
        un_bus: true,
        ..Config::standard()
    })
    .await;
    e.tous_en_marche().await;
    let mut pair = e.banc.pair("a").unwrap();
    for i in 0..200u8 {
        pair.send(t(ID_B_VERS_A, &[0xC0, i])).await.unwrap();
        sleep(MS).await;
    }
    sleep(SEC).await;
    assert_eq!(e.lancements("liaison-a"), 1);
    assert_eq!(e.a.recevoir(SEC).await, Ok(vec![0]));
    // Les 64 trames encore en file sont remises une à une : on les vide, puis un message frais passe.
    while e.a.recevoir(SEC).await.is_ok() {}
    pair.send(t(ID_B_VERS_A, &[0xC0, 0xEE])).await.unwrap();
    assert_eq!(e.a.recevoir(SEC).await, Ok(vec![0xEE]));
    assert_eq!(e.lancements("liaison-a"), 1);
    e.banc.demonter().await;
}

/// Table du §4 : en `Rejet`, une trame invalide ou un début au numéro non nul n'est pas tracé une seconde fois.
#[test]
fn en_rejet_rien_n_est_retrace() {
    let mut rea = Reassemblage::new();
    let flux = [
        t(ID_A_VERS_B, &[0x05]),
        t(ID_A_VERS_B, &[]),
        t(ID_A_VERS_B, &[BIT_DEBUT | 5]),
        t(ID_A_VERS_B, &[0x06]),
    ];
    let (m, a) = jouer(&mut rea, &flux);
    assert!(m.is_empty());
    assert_eq!(a, vec![Abandon::SansDebut]);
}
