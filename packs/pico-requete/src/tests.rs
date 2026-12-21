//! Essais du pack : d'abord sur un lien direct (la boucle du répondeur dans une tâche de test), puis sur le
//! banc du harnais (horloge simulée, aucune attente réelle). Les valeurs chiffrées sont des données d'essai
//! (Q-43). Un passage sur un lien d'essai ne prouve rien sur du matériel.

use super::*;
use fluxrust_core::{CanDriver, CanFrame, Dependance};
use fluxrust_pack_pico_liaison as liaison;
use fluxrust_runtime::harnais::{
    ecarts_de_conformite, module_essai, Banc, BusEssai, PlanEssai, RapportBanc,
};
use fluxrust_runtime::{
    lien_memoire, lien_virtuel, verifier, Assemblage, ErreurRegistre, ErreurService, EtatModule,
    GenreLien, Inscription, Liaison, Lien, LienAssemble, LienModule, ModuleContext, Orchestre,
    ReglagesLien, ReglagesLienVirtuel, Ressources, Suivi,
};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{sleep, Instant};

const SEC: Duration = Duration::from_secs(1);
const MS: Duration = Duration::from_millis(1);
const TAILLE: ReglagesLien = ReglagesLien {
    taille_max: 448,
    capacite: 1,
};
const REG: ReglagesRepondeur = ReglagesRepondeur {
    ecoute: Duration::from_millis(100),
    echeance_reponse: Duration::from_millis(500),
};

fn motif(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

fn paire() -> (Lien, Lien) {
    lien_memoire(TAILLE).unwrap()
}

fn paire_virtuelle(latence: Duration) -> (Lien, Lien) {
    lien_virtuel(
        "essai",
        1,
        ReglagesLienVirtuel {
            lien: TAILLE,
            latence,
            perte_pm: 0,
        },
    )
    .unwrap()
}

// ---------------------------------------------------------------- lien direct

/// La boucle du répondeur dans une tâche de test ; `fin` l'arrête et rend le lien (gardé ouvert).
struct Rep<P> {
    arret: oneshot::Sender<()>,
    tache: JoinHandle<(Result<Bilan, ErreurModule>, P)>,
}

fn lancer<P: PointAcces + 'static>(mut lien: P) -> Rep<P> {
    let (arret, rx) = oneshot::channel::<()>();
    let tache = tokio::spawn(async move {
        let r = boucle(
            &mut lien,
            async {
                let _ = rx.await;
            },
            REG,
            |_| {},
        )
        .await;
        (r, lien)
    });
    Rep { arret, tache }
}

impl<P> Rep<P> {
    async fn fin(self) -> (Bilan, P) {
        self.arret.send(()).unwrap();
        let (r, lien) = self.tache.await.unwrap();
        (r.unwrap(), lien)
    }
}

/// Un faux répondeur : lit une requête, rend les octets choisis, une réponse par requête.
fn faux(mut b: Lien, reponses: Vec<Vec<u8>>) -> JoinHandle<Lien> {
    tokio::spawn(async move {
        for r in reponses {
            b.recevoir(10 * SEC).await.unwrap();
            b.envoyer(&r, SEC).await.unwrap();
        }
        b
    })
}

/// Octets bruts, sans passer par `demander`.
async fn brut<P: PointAcces>(s: &mut Session<P>, message: &[u8]) -> Vec<u8> {
    s.lien.envoyer(message, SEC).await.unwrap();
    s.lien.recevoir(SEC).await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn echo_rend_les_octets() {
    let (a, b) = paire();
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    for n in [0, 1, 447] {
        let m = motif(n);
        assert_eq!(
            s.demander(Requete::Echo(&m), SEC).await,
            Ok(Reponse::Echo(m)),
            "longueur {n}"
        );
    }
    rep.fin().await;
}

#[tokio::test(start_paused = true)]
async fn echo_de_448_octets_est_trop_grand() {
    let (a, _b) = paire();
    let mut s = Session::nouvelle(a);
    assert_eq!(
        s.demander(Requete::Echo(&motif(448)), SEC).await,
        Err(ErreurRequete::TropGrand)
    );
    assert_eq!(s.lien.compteurs().envoyes, 0);
    assert!(!s.en_doute);
}

#[tokio::test(start_paused = true)]
async fn compter_compte_tous_les_messages_recus() {
    let (a, b) = paire();
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    assert_eq!(
        s.demander(Requete::Echo(b"x"), SEC).await,
        Ok(Reponse::Echo(b"x".to_vec()))
    );
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Ok(Reponse::Compte(2))
    );
    assert_eq!(brut(&mut s, &[0x7F]).await, vec![0x01]);
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Ok(Reponse::Compte(4))
    );
    let (bilan, _b) = rep.fin().await;
    assert!(bilan.complet);
    assert_eq!(bilan.resume, "4 reçus, 0 réponses non remises");
}

#[tokio::test(start_paused = true)]
async fn type_inconnu_et_message_vide_sont_refuses() {
    let (a, b) = paire();
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    assert_eq!(brut(&mut s, &[0x7F]).await, vec![0x01]);
    assert_eq!(brut(&mut s, &[]).await, vec![0x01]);
    rep.fin().await;
}

#[tokio::test(start_paused = true)]
async fn compter_avec_un_corps_est_refuse() {
    let (a, b) = paire();
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    assert_eq!(brut(&mut s, &[0x02, 0x00]).await, vec![0x02]);
    rep.fin().await;
}

#[tokio::test(start_paused = true)]
async fn refus_du_repondeur_est_type() {
    let (a, b) = paire();
    let f = faux(b, vec![vec![0x01], vec![0x02]]);
    let mut s = Session::nouvelle(a);
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Err(ErreurRequete::Refusee(Refus::TypeInconnu))
    );
    assert_eq!(
        s.demander(Requete::Echo(b"x"), SEC).await,
        Err(ErreurRequete::Refusee(Refus::CorpsInvalide))
    );
    f.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reponse_mal_formee_est_signalee() {
    let (a, b) = paire();
    let f = faux(
        b,
        vec![
            vec![],
            vec![0x09],
            vec![0x01, 0x00],
            vec![0x00, 1, 2],
            vec![0x02, 0],
        ],
    );
    let mut s = Session::nouvelle(a);
    for _ in 0..5 {
        assert_eq!(
            s.demander(Requete::Compter, SEC).await,
            Err(ErreurRequete::ReponseInvalide)
        );
        assert!(!s.en_doute, "la réponse a été lue");
    }
    f.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn echeance_sans_repondeur_a_l_instant_exact() {
    let (a, _b) = paire();
    let mut s = Session::nouvelle(a);
    let debut = Instant::now();
    assert_eq!(
        s.demander(Requete::Compter, 200 * MS).await,
        Err(ErreurRequete::Echeance)
    );
    let ecoule = debut.elapsed();
    assert!(
        ecoule >= 199 * MS && ecoule <= 201 * MS,
        "écoulé : {ecoule:?}"
    );
    assert!(s.en_doute);
}

#[tokio::test(start_paused = true)]
async fn echeance_borne_l_envoi_et_l_attente_ensemble() {
    let (a, mut b) = paire();
    let mut s = Session::nouvelle(a);
    // Le lien est plein : l'envoi attend que le pair lise (à 600 ms), puis le pair répond trop tard (à 1,2 s).
    s.lien.envoyer(&[9], SEC).await.unwrap();
    let pair = tokio::spawn(async move {
        sleep(600 * MS).await;
        b.recevoir(SEC).await.unwrap();
        b.recevoir(SEC).await.unwrap();
        sleep(600 * MS).await;
        b.envoyer(&[0x01], SEC).await.unwrap();
        b
    });
    let debut = Instant::now();
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Err(ErreurRequete::Echeance)
    );
    let ecoule = debut.elapsed();
    assert!(ecoule <= SEC + MS, "plus que l'échéance : {ecoule:?}");
    assert!(ecoule >= SEC - MS, "avant l'échéance : {ecoule:?}");
    pair.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reponse_tardive_est_jetee_avant_la_requete_suivante() {
    let (a, b) = paire_virtuelle(300 * MS);
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    assert_eq!(
        s.demander(Requete::Compter, 100 * MS).await,
        Err(ErreurRequete::Echeance)
    );
    // La requête arrive à 300 ms, sa réponse à 600 ms : elle attend dans le lien.
    sleep(2 * SEC).await;
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Ok(Reponse::Compte(2)),
        "la réponse tardive (compte 1) devait être jetée"
    );
    rep.fin().await;
}

/// Limite de C5, non fermée : sans identifiant de corrélation, la réponse tardive de la requête 1, arrivée
/// après l'envoi de la requête 2, est prise pour la réponse de la requête 2.
#[tokio::test(start_paused = true)]
async fn reponse_tardive_apres_l_envoi_suivant_est_prise_pour_sa_reponse() {
    let (a, b) = paire_virtuelle(300 * MS);
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    // Requête 1 : échéance à 100 ms, sa réponse n'arrivera qu'à 600 ms.
    assert_eq!(
        s.demander(Requete::Compter, 100 * MS).await,
        Err(ErreurRequete::Echeance)
    );
    // Requête 2, envoyée à 100 ms, avant l'arrivée de la réponse 1 : le vidage ne trouve rien.
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Ok(Reponse::Compte(1)),
        "c'est la réponse de la requête 1, prise pour celle de la requête 2"
    );
    rep.fin().await;
}

#[tokio::test(start_paused = true)]
async fn annulation_ne_laisse_rien() {
    let (a, b) = paire();
    let mut s = Session::nouvelle(a);
    tokio::select! {
        biased;
        _ = s.demander(Requete::Compter, 10 * SEC) => panic!("personne ne répond"),
        () = sleep(50 * MS) => {}
    }
    assert_eq!(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks(),
        0
    );
    assert!(s.en_doute);
    // Le répondeur arrive : il lit la requête abandonnée et y répond ; la session la jette.
    let rep = lancer(b);
    sleep(10 * MS).await;
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Ok(Reponse::Compte(2))
    );
    rep.fin().await;
}

#[tokio::test(start_paused = true)]
async fn lien_ferme_rend_ferme() {
    let (a, b) = paire();
    drop(b);
    let mut s = Session::nouvelle(a);
    assert_eq!(
        s.demander(Requete::Compter, SEC).await,
        Err(ErreurRequete::Ferme)
    );
}

/// Le même scénario sur n'importe quel lien : les résultats sont rendus en texte pour être comparés.
async fn scenario<P: PointAcces + 'static>(a: P, b: P) -> Vec<String> {
    let rep = lancer(b);
    let mut s = Session::nouvelle(a);
    let mut v = vec![];
    v.push(format!(
        "{:?}",
        s.demander(Requete::Echo(b"abc"), SEC).await
    ));
    v.push(format!("{:?}", s.demander(Requete::Compter, SEC).await));
    v.push(format!("{:?}", brut(&mut s, &[0x7F]).await));
    v.push(format!("{:?}", brut(&mut s, &[0x02, 0x00]).await));
    v.push(format!("{:?}", s.demander(Requete::Compter, SEC).await));
    // Le répondeur s'arrête, son lien reste ouvert : plus personne ne répond.
    let (bilan, _b) = rep.fin().await;
    v.push(format!(
        "{:?}",
        s.demander(Requete::Compter, 100 * MS).await
    ));
    v.push(bilan.resume);
    v
}

#[tokio::test(start_paused = true)]
async fn meme_scenario_sur_deux_liens() {
    let (a, b) = paire();
    let memoire = scenario(a, b).await;
    let (a, b) = paire_virtuelle(10 * MS);
    let virtuel = scenario(a, b).await;
    assert_eq!(memoire, virtuel);
    assert_eq!(
        memoire,
        vec![
            "Ok(Echo([97, 98, 99]))",
            "Ok(Compte(2))",
            "[1]",
            "[2]",
            "Ok(Compte(5))",
            "Err(Echeance)",
            "5 reçus, 0 réponses non remises",
        ]
    );
}

// ---------------------------------------------------------------- banc

fn bilan_vide() -> Bilan {
    Bilan {
        complet: true,
        resume: String::new(),
    }
}

enum Ordre {
    Echo(Vec<u8>),
    Compter,
    Echouer,
    Paniquer,
}

/// Ce que le test tient pour piloter un demandeur par des canaux bornés.
struct Pilote {
    ordres: mpsc::Sender<Ordre>,
    retours: mpsc::Receiver<Result<Reponse, ErreurRequete>>,
}

impl Pilote {
    async fn demander(&mut self, o: Ordre) -> Result<Reponse, ErreurRequete> {
        self.ordres.send(o).await.unwrap();
        self.retours.recevoir_un().await
    }
    async fn compter(&mut self) -> Result<Reponse, ErreurRequete> {
        self.demander(Ordre::Compter).await
    }
}

trait RecevoirUn {
    async fn recevoir_un(&mut self) -> Result<Reponse, ErreurRequete>;
}

impl RecevoirUn for mpsc::Receiver<Result<Reponse, ErreurRequete>> {
    async fn recevoir_un(&mut self) -> Result<Reponse, ErreurRequete> {
        self.recv().await.unwrap()
    }
}

/// Le demandeur d'essai : le même `MANIFESTE`, une `Session` sur son lien, des ordres par canal.
fn demandeur() -> (PointEntree, Pilote) {
    let (otx, orx) = mpsc::channel(4);
    let (rtx, rrx) = mpsc::channel(4);
    let orx = Arc::new(tokio::sync::Mutex::new(orx));
    let entree = point_entree(move |ctx| {
        let (orx, rtx) = (orx.clone(), rtx.clone());
        async move {
            let mut s = Session::nouvelle(ctx.lien(ROLE_LIEN)?);
            ctx.pret();
            let mut orx = orx.lock().await;
            loop {
                tokio::select! {
                    biased;
                    () = ctx.arret() => break,
                    o = orx.recv() => match o {
                        None => break,
                        Some(Ordre::Echo(c)) => {
                            let r = s.demander(Requete::Echo(&c), 5 * SEC).await;
                            rtx.send(r).await.ok();
                        }
                        Some(Ordre::Compter) => {
                            let r = s.demander(Requete::Compter, 5 * SEC).await;
                            rtx.send(r).await.ok();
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

async fn tous_en_marche(banc: &Banc, instances: &[&str]) {
    for i in instances {
        assert!(
            banc.attendre(i, EtatModule::EnMarche, 10 * SEC).await,
            "{i}"
        );
    }
}

// ---- Assemblage 1 : demandeur, liaison, bus virtuel, liaison, répondeur.

async fn monter_chaine() -> (Banc, Pilote) {
    let reglages = |cote| liaison::ReglagesLiaison {
        cote,
        echeance_trame: SEC,
        echeance_remise: 500 * MS,
        ecoute: 100 * MS,
    };
    let (ed, pilote) = demandeur();
    let modules = vec![
        module_essai(
            "liaison-a",
            &liaison::MANIFESTE,
            &[(liaison::ROLE_BUS, "a")],
            liaison::entree(reglages(liaison::Cote::A)),
        ),
        module_essai(
            "demandeur",
            &MANIFESTE,
            &[(ROLE_LIEN, "liaison-a.pico")],
            ed,
        ),
        module_essai(
            "liaison-b",
            &liaison::MANIFESTE,
            &[(liaison::ROLE_BUS, "a")],
            liaison::entree(reglages(liaison::Cote::B)),
        ),
        module_essai(
            "repondeur",
            &MANIFESTE,
            &[(ROLE_LIEN, "liaison-b.pico")],
            repondeur(REG),
        ),
    ];
    let liens = ["liaison-a.pico", "liaison-b.pico"]
        .iter()
        .map(|r| LienAssemble {
            ressource: r.to_string(),
            genre: GenreLien::Memoire(liaison::REGLAGES_LIEN),
        })
        .collect();
    let banc = Banc::monter(PlanEssai {
        bus: vec![BusEssai::neutre("a", 1)],
        espaces: vec![],
        liens,
        modules,
    })
    .await
    .unwrap();
    (banc, pilote)
}

#[tokio::test(start_paused = true)]
async fn chaine_complete_sur_le_bus() {
    let (banc, mut pilote) = monter_chaine().await;
    tous_en_marche(&banc, &["liaison-a", "demandeur", "liaison-b", "repondeur"]).await;
    let mut pair = banc.pair("a").unwrap();
    let bruit = |id: u32| CanFrame::new(id, false, &[0xC0, 1, 2]).unwrap();
    // Des trames d'autres identifiants avant et pendant l'échange : le filtre de la liaison les écarte (C13).
    pair.send(bruit(0x123)).await.unwrap();
    let m = motif(447);
    assert_eq!(
        pilote.demander(Ordre::Echo(m.clone())).await,
        Ok(Reponse::Echo(m))
    );
    pair.send(bruit(0x602)).await.unwrap();
    assert_eq!(pilote.compter().await, Ok(Reponse::Compte(2)));
    pair.send(bruit(0x700)).await.unwrap();
    assert_eq!(pilote.compter().await, Ok(Reponse::Compte(3)));
    let r = banc.demonter().await;
    for i in ["liaison-a", "demandeur", "liaison-b", "repondeur"] {
        assert!(ecarts_de_conformite(&r, i).is_empty(), "{i}");
    }
}

// ---- Assemblage 2 : le même pack, sans `pico-liaison` ; un module « pont » d'essai relaie deux liens virtuels.

static PONT: Manifeste = Manifeste {
    id: "pont-essai",
    version: Version::new(0, 1, 0),
    api: API,
    besoins: &[],
    dependances: &[],
    fournit: &["a", "b"],
    budgets: Budgets {
        // Deux liens fournis, deux extrémités ; une file d'un message chacune. Une extrémité de plus le
        // temps de remplacer celle d'un consommateur relancé.
        file_entree: 3,
        sessions: 5,
        travaux: 0,
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        disque_octets: 0,
    },
    delai_arret: Duration::from_secs(5),
    delai_demarrage: Duration::from_secs(1),
    battement_max: None,
};

async fn prendre(
    ctx: &ModuleContext,
    liens: &mut fluxrust_runtime::LiensFournis,
) -> Result<Option<LienModule>, ErreurModule> {
    loop {
        tokio::select! {
            biased;
            () = ctx.arret() => return Ok(None),
            r = liens.suivant(100 * MS) => if let Some((_, e)) = r? {
                return Ok(Some(e));
            },
        }
    }
}

/// Le pont relaie les messages d'un lien à l'autre ; un message sur `echec` le fait échouer (relançable).
fn pont(echec: Arc<tokio::sync::Mutex<mpsc::Receiver<()>>>) -> PointEntree {
    point_entree(move |ctx| {
        let echec = echec.clone();
        async move {
            let mut la = ctx.lien_fourni("a")?;
            let mut lb = ctx.lien_fourni("b")?;
            ctx.pret();
            let (Some(mut ea), Some(mut eb)) =
                (prendre(&ctx, &mut la).await?, prendre(&ctx, &mut lb).await?)
            else {
                return Ok(bilan_vide());
            };
            let mut echec = echec.lock().await;
            loop {
                tokio::select! {
                    biased;
                    () = ctx.arret() => break,
                    Some(()) = echec.recv() => {
                        return Err(ErreurModule::Transitoire("échec d'essai".to_string()))
                    }
                    m = ea.recevoir(100 * MS) => match m {
                        Ok(m) => drop(eb.envoyer(&m, SEC).await),
                        Err(ErreurTransport::Ferme) => match prendre(&ctx, &mut la).await? {
                            Some(e) => ea = e,
                            None => break,
                        },
                        Err(_) => {}
                    },
                    m = eb.recevoir(100 * MS) => match m {
                        Ok(m) => drop(ea.envoyer(&m, SEC).await),
                        Err(ErreurTransport::Ferme) => match prendre(&ctx, &mut lb).await? {
                            Some(e) => eb = e,
                            None => break,
                        },
                        Err(_) => {}
                    },
                }
            }
            Ok(bilan_vide())
        }
    })
}

fn liens_pont() -> Vec<LienAssemble> {
    ["pont.a", "pont.b"]
        .iter()
        .map(|r| LienAssemble {
            ressource: r.to_string(),
            genre: GenreLien::Virtuel {
                graine: 1,
                reglages: ReglagesLienVirtuel {
                    lien: TAILLE,
                    latence: 5 * MS,
                    perte_pm: 0,
                },
            },
        })
        .collect()
}

fn modules_pont(
    demandeur: PointEntree,
    manifeste: &'static Manifeste,
    echec: Arc<tokio::sync::Mutex<mpsc::Receiver<()>>>,
) -> Vec<fluxrust_runtime::ModuleALancer> {
    vec![
        module_essai("pont", &PONT, &[], pont(echec)),
        module_essai("demandeur", manifeste, &[(ROLE_LIEN, "pont.a")], demandeur),
        module_essai(
            "repondeur",
            manifeste,
            &[(ROLE_LIEN, "pont.b")],
            repondeur(REG),
        ),
    ]
}

struct Pont {
    banc: Banc,
    pilote: Pilote,
    /// Un message ici fait échouer le pont une fois.
    echec: mpsc::Sender<()>,
}

async fn monter_pont_avec(
    demandeur: PointEntree,
    manifeste: &'static Manifeste,
) -> (Banc, mpsc::Sender<()>) {
    let (etx, erx) = mpsc::channel(1);
    let banc = Banc::monter(PlanEssai {
        bus: vec![],
        espaces: vec![],
        liens: liens_pont(),
        modules: modules_pont(demandeur, manifeste, Arc::new(tokio::sync::Mutex::new(erx))),
    })
    .await
    .unwrap();
    (banc, etx)
}

async fn monter_pont() -> Pont {
    let (ed, pilote) = demandeur();
    let (banc, echec) = monter_pont_avec(ed, &MANIFESTE).await;
    tous_en_marche(&banc, &["pont", "demandeur", "repondeur"]).await;
    Pont {
        banc,
        pilote,
        echec,
    }
}

#[tokio::test(start_paused = true)]
async fn meme_pack_sur_un_lien_virtuel_sans_liaison() {
    let mut p = monter_pont().await;
    let m = motif(447);
    assert_eq!(
        p.pilote.demander(Ordre::Echo(m.clone())).await,
        Ok(Reponse::Echo(m))
    );
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(2)));
    let r = p.banc.demonter().await;
    for i in ["pont", "demandeur", "repondeur"] {
        assert!(ecarts_de_conformite(&r, i).is_empty(), "{i}");
    }
}

#[tokio::test(start_paused = true)]
async fn repondeur_sans_droit_est_refuse() {
    // Fuite voulue, tests seulement : le banc exige un manifeste `'static`.
    let sans: &'static Manifeste = Box::leak(Box::new(Manifeste {
        besoins: &[],
        ..MANIFESTE
    }));
    let banc = Banc::monter(PlanEssai {
        bus: vec![],
        espaces: vec![],
        liens: vec![],
        modules: vec![module_essai("repondeur", sans, &[], repondeur(REG))],
    })
    .await
    .unwrap();
    assert!(
        banc.attendre("repondeur", EtatModule::Arrete, 10 * SEC)
            .await
    );
    sleep(10 * SEC).await;
    let s = banc.suivi("repondeur").unwrap().sante();
    assert_eq!(s.lancements, 1);
    assert!(matches!(
        s.derniere_erreur,
        Some(ErreurModule::Configuration(_))
    ));
    let r = banc.demonter().await;
    let m = r.module("repondeur").unwrap();
    assert_eq!(m.compteurs.refus_droits, 1);
    assert_eq!(m.refus.len(), 1);
    assert_eq!(m.refus[0].service, "lien");
}

#[tokio::test(start_paused = true)]
async fn le_pack_n_a_aucun_droit_sur_le_bus() {
    assert!(MANIFESTE
        .besoins
        .iter()
        .all(|b| !b.capacite.starts_with("can.")));
    // Un module sous le même manifeste ne peut pas émettre sur le rôle `lien`.
    let (tx, mut rx) = mpsc::channel(1);
    let sonde = point_entree(move |ctx| {
        let tx = tx.clone();
        async move {
            ctx.pret();
            tx.send(ctx.can_emettre(ROLE_LIEN).err()).await.ok();
            ctx.arret().await;
            Ok(bilan_vide())
        }
    });
    let (banc, _echec) = monter_pont_avec(sonde, &MANIFESTE).await;
    assert_eq!(rx.recv().await, Some(Some(ErreurService::DroitRefuse)));
    banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn manifeste_d_api_incompatible_est_refuse() {
    let vieux: &'static Manifeste = Box::leak(Box::new(Manifeste {
        api: Version::new(1, 0, 0),
        ..MANIFESTE
    }));
    let (ed, _pilote) = demandeur();
    let (_etx, erx) = mpsc::channel(1);
    let r = Orchestre::demarrer(
        Ressources {
            fabric: None,
            espaces: vec![],
            liens: liens_pont(),
        },
        modules_pont(ed, vieux, Arc::new(tokio::sync::Mutex::new(erx))),
    );
    let e = r.err();
    assert!(
        matches!(e, Some(ErreurRegistre::ApiIncompatible { .. })),
        "{e:?}"
    );
}

#[test]
fn dependance_de_version_trop_haute_est_refusee() {
    static EXIGE: Manifeste = Manifeste {
        dependances: &[Dependance {
            id: "pico-liaison",
            version_min: Version::new(9, 0, 0),
            optionnelle: false,
        }],
        ..MANIFESTE
    };
    let ins = |instance: &str, manifeste: &'static Manifeste, role: &'static str, res: &str| {
        Inscription {
            instance: instance.to_string(),
            manifeste,
            liaisons: vec![Liaison {
                role,
                ressource: res.to_string(),
            }],
        }
    };
    let a = Assemblage {
        bus: vec!["a".to_string()],
        espaces: vec![],
        inscriptions: vec![
            ins("liaison-b", &liaison::MANIFESTE, liaison::ROLE_BUS, "a"),
            ins("repondeur", &EXIGE, ROLE_LIEN, "liaison-b.pico"),
        ],
    };
    let attendu = Some(ErreurRegistre::DependanceIncompatible {
        id: "pico-requete".to_string(),
        dependance: "pico-liaison".to_string(),
    });
    assert_eq!(verifier(&a).err(), attendu);
    assert_eq!(verifier(&a).err(), attendu);
}

#[tokio::test(start_paused = true)]
async fn fournisseur_relance_le_repondeur_revient() {
    let mut p = monter_pont().await;
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(1)));
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(2)));
    p.echec.send(()).await.unwrap();
    attendre_lancements(&p.banc.suivi("pont").unwrap(), 2).await;
    // Le répondeur a lu `Ferme` et s'est relancé ; le demandeur doit lui aussi reprendre un lien.
    attendre_lancements(&p.banc.suivi("repondeur").unwrap(), 2).await;
    p.pilote.ordres.send(Ordre::Echouer).await.unwrap();
    attendre_lancements(&p.banc.suivi("demandeur").unwrap(), 2).await;
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(1)));
    assert_eq!(p.banc.suivi("pont").unwrap().sante().lancements, 2);
    p.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn panique_du_demandeur_ne_relance_pas_le_repondeur() {
    let mut p = monter_pont().await;
    p.pilote.ordres.send(Ordre::Paniquer).await.unwrap();
    attendre_lancements(&p.banc.suivi("demandeur").unwrap(), 2).await;
    assert_eq!(p.banc.suivi("repondeur").unwrap().sante().lancements, 1);
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(1)));
    p.banc.demonter().await;
}

#[tokio::test(start_paused = true)]
async fn budgets_pris_puis_rendus() {
    let mut p = monter_pont().await;
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(1)));
    let c = p.banc.compteurs("repondeur").unwrap();
    assert_eq!((c.sessions.courant, c.sessions.limite), (1, 1));
    assert_eq!((c.file_entree.courant, c.file_entree.limite), (1, 1));
    assert_eq!(
        (c.sessions.refus, c.file_entree.refus, c.travaux.refus),
        (0, 0, 0)
    );
    let r = p.banc.demonter().await;
    let c = r.module("repondeur").unwrap().compteurs;
    assert_eq!(
        (c.sessions.courant, c.file_entree.courant, c.travaux.courant),
        (0, 0, 0)
    );
}

#[tokio::test(start_paused = true)]
async fn arret_rend_un_bilan_complet() {
    let mut p = monter_pont().await;
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(1)));
    assert_eq!(p.pilote.compter().await, Ok(Reponse::Compte(2)));
    let r = p.banc.demonter().await;
    assert!(ecarts_de_conformite(&r, "repondeur").is_empty());
    let b = bilan_de(&r, "repondeur");
    assert!(b.complet);
    assert_eq!(b.resume, "2 reçus, 0 réponses non remises");
}
