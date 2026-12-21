//! Essais de conformité du modèle, sur le banc du harnais. Un passage ici ne prouve rien sur du matériel.

use fluxrust_core::{CanDriver, CanFrame, Manifeste};
use fluxrust_pack_modele::{entree, MANIFESTE, ROLE_BUS};
use fluxrust_runtime::harnais::{
    ecarts_de_conformite, module_essai, Banc, BusEssai, Ecart, ErreurBanc, PlanEssai,
};
use fluxrust_runtime::{ErreurModule, ErreurRegistre, ErreurService, EtatModule, ModuleALancer};
use std::time::Duration;

const SEC: Duration = Duration::from_secs(1);
const LAISSER_LIRE: Duration = Duration::from_millis(10);

fn plan(bus: &[&str], modules: Vec<ModuleALancer>) -> PlanEssai {
    PlanEssai {
        bus: bus
            .iter()
            .zip(1u64..)
            .map(|(nom, graine)| BusEssai::neutre(nom, graine))
            .collect(),
        espaces: vec![],
        liens: vec![],
        modules,
    }
}

fn trame(id: u32, etendu: bool) -> CanFrame {
    CanFrame::new(id, etendu, &[1]).unwrap()
}

async fn emettre(banc: &Banc, bus: &str, trames: &[CanFrame]) {
    let mut pair = banc.pair(bus).unwrap();
    for t in trames {
        pair.send(*t).await.unwrap();
    }
    tokio::time::sleep(LAISSER_LIRE).await;
}

#[tokio::test(start_paused = true)]
async fn modele_demarre_compte_et_s_arrete_sans_ecart() {
    let m = module_essai("m", &MANIFESTE, &[(ROLE_BUS, "a")], entree());
    let banc = Banc::monter(plan(&["a"], vec![m])).await.unwrap();
    assert!(banc.attendre("m", EtatModule::EnMarche, SEC).await);
    emettre(
        &banc,
        "a",
        &[
            trame(0x701, false),
            trame(0x70F, false),
            trame(0x6FF, false),
            trame(0x710, false),
            trame(0x701, true),
        ],
    )
    .await;
    let r = banc.demonter().await;
    let bilan = r
        .module("m")
        .unwrap()
        .etat
        .sante
        .as_ref()
        .unwrap()
        .bilan
        .clone()
        .unwrap();
    assert!(bilan.complet);
    assert_eq!(bilan.resume, "2 trames vues, 0 perdues");
    assert!(ecarts_de_conformite(&r, "m").is_empty());
    assert!(r.fabric_arretee);
}

#[tokio::test(start_paused = true)]
async fn deux_instances_ne_comptent_que_leur_bus() {
    let ma = module_essai("ma", &MANIFESTE, &[(ROLE_BUS, "a")], entree());
    let mb = module_essai("mb", &MANIFESTE, &[(ROLE_BUS, "b")], entree());
    let banc = Banc::monter(plan(&["a", "b"], vec![ma, mb])).await.unwrap();
    assert!(banc.attendre("ma", EtatModule::EnMarche, SEC).await);
    assert!(banc.attendre("mb", EtatModule::EnMarche, SEC).await);
    emettre(&banc, "a", &[trame(0x701, false), trame(0x702, false)]).await;
    emettre(&banc, "b", &[trame(0x703, false)]).await;
    let r = banc.demonter().await;
    let resume = |i: &str| {
        r.module(i)
            .unwrap()
            .etat
            .sante
            .as_ref()
            .unwrap()
            .bilan
            .clone()
            .unwrap()
            .resume
    };
    assert_eq!(resume("ma"), "2 trames vues, 0 perdues");
    assert_eq!(resume("mb"), "1 trames vues, 0 perdues");
    assert!(ecarts_de_conformite(&r, "ma").is_empty());
    assert!(ecarts_de_conformite(&r, "mb").is_empty());
}

#[tokio::test(start_paused = true)]
async fn role_non_lie_refuse_l_assemblage() {
    let sans = module_essai("m", &MANIFESTE, &[], entree());
    let e = Banc::monter(plan(&["a"], vec![sans])).await.err();
    assert!(matches!(
        e,
        Some(ErreurBanc::Assemblage(ErreurRegistre::RoleNonLie { .. }))
    ));
    let absent = module_essai("m", &MANIFESTE, &[(ROLE_BUS, "absent")], entree());
    let e = Banc::monter(plan(&["a"], vec![absent])).await.err();
    assert!(matches!(
        e,
        Some(ErreurBanc::Assemblage(ErreurRegistre::RoleNonLie { .. }))
    ));
}

#[tokio::test(start_paused = true)]
async fn sans_le_besoin_declare_l_acces_est_refuse_et_compte() {
    // Fuite voulue : l'essai a besoin d'un manifeste `'static`, et le banc s'arrête avec le test.
    let sans: &'static Manifeste = Box::leak(Box::new(Manifeste {
        besoins: &[],
        ..MANIFESTE
    }));
    let m = module_essai("m", sans, &[], entree());
    let banc = Banc::monter(plan(&["a"], vec![m])).await.unwrap();
    assert!(banc.attendre("m", EtatModule::Arrete, SEC).await);
    assert_eq!(banc.instantane("a").unwrap().abonnements, 0);
    let r = banc.demonter().await;
    let m = r.module("m").unwrap();
    let sante = m.etat.sante.as_ref().unwrap();
    assert!(matches!(
        sante.derniere_erreur,
        Some(ErreurModule::Configuration(_))
    ));
    assert!(sante.bilan.is_none());
    assert_eq!(sante.lancements, 1);
    assert_eq!(m.compteurs.refus_droits, 1);
    assert_eq!(m.refus.len(), 1);
    assert_eq!(m.refus[0].service, "can_lire");
    assert_eq!(m.refus[0].role, None);
    assert_eq!(m.refus[0].erreur, ErreurService::DroitRefuse);
    let e = ecarts_de_conformite(&r, "m");
    for attendu in [
        Ecart::PasEnMarche,
        Ecart::SansBilan,
        Ecart::Refus {
            droits: 1,
            indisponibles: 0,
        },
    ] {
        assert!(e.contains(&attendu), "{attendu:?} absent de {e:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn battement_tenu_sur_un_bus_muet() {
    let m = module_essai("m", &MANIFESTE, &[(ROLE_BUS, "a")], entree());
    let banc = Banc::monter(plan(&["a"], vec![m])).await.unwrap();
    assert!(banc.attendre("m", EtatModule::EnMarche, SEC).await);
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let s = banc.suivi("m").unwrap().sante();
    assert_eq!((s.etat, s.lancements), (EtatModule::EnMarche, 1));
    let r = banc.demonter().await;
    let bilan = r
        .module("m")
        .unwrap()
        .etat
        .sante
        .as_ref()
        .unwrap()
        .bilan
        .clone()
        .unwrap();
    assert_eq!(bilan.resume, "0 trames vues, 0 perdues");
    assert!(ecarts_de_conformite(&r, "m").is_empty());
}

#[tokio::test(start_paused = true)]
async fn rafale_plus_longue_que_la_file_compte_la_perte() {
    let m = module_essai("m", &MANIFESTE, &[(ROLE_BUS, "a")], entree());
    let banc = Banc::monter(plan(&["a"], vec![m])).await.unwrap();
    assert!(banc.attendre("m", EtatModule::EnMarche, SEC).await);
    // Vingt trames d'un trait pour une file de seize : le module ne lit qu'une fois la rafale passée.
    emettre(&banc, "a", &[trame(0x701, false); 20]).await;
    let r = banc.demonter().await;
    let bilan = r
        .module("m")
        .unwrap()
        .etat
        .sante
        .as_ref()
        .unwrap()
        .bilan
        .clone()
        .unwrap();
    assert!(!bilan.complet);
    assert_eq!(bilan.resume, "16 trames vues, 4 perdues");
    assert_eq!(ecarts_de_conformite(&r, "m"), [Ecart::BilanIncomplet]);
}
