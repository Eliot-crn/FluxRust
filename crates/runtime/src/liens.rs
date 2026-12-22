//! Liens de messages bornés entre modules : un lien en mémoire (une file bornée par sens) et un lien virtuel
//! de remplacement (latence et perte tirées d'une graine). Les deux rendent le même type `Lien`.
//!
//! Le trait `PointAcces` et `ErreurTransport` sont dans `fluxrust-core`.
//! Hors de ce fichier (paquets suivants) : droits (`Refus`), câblage par l'orchestre, budgets.
//! Ce que rien ne prouve ici : un lien virtuel ne dit rien d'un matériel.

use crate::virtuel::{fnv1a, Generateur};
use fluxrust_core::{ErreurTransport, PointAcces};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout, Instant};

/// Réglages d'un lien. Aucune valeur par défaut : rien n'est mesuré (Q-06, Q-07).
/// Mémoire retenue au pire : `capacite × taille_max` octets par sens en mémoire ; `(capacite + 1) × taille_max`
/// par sens en virtuel (le colis retenu pour sa latence a déjà libéré sa place en file).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesLien {
    /// Longueur maximale d'un message, en octets. 0 est permis : seul le message vide passe.
    pub taille_max: usize,
    /// Messages en file, par sens. Au moins 1.
    pub capacite: usize,
}

/// Réglages d'un lien virtuel. Un passage en virtuel ne prouve rien sur du matériel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReglagesLienVirtuel {
    pub lien: ReglagesLien,
    /// Délai entre l'envoi et le moment où le message peut être reçu. Le même dans les deux sens.
    pub latence: Duration,
    /// Pertes, pour mille messages acceptés. De 0 à 1000.
    pub perte_pm: u16,
}

/// Refus de créer un lien. Le texte nomme le champ fautif.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErreurLien {
    Reglage(&'static str),
}

impl std::fmt::Display for ErreurLien {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reglage(champ) => write!(f, "réglage invalide : {champ}"),
        }
    }
}

impl std::error::Error for ErreurLien {}

/// Compteurs d'une extrémité (les siens seulement).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompteursLien {
    /// `envoyer` a rendu `Ok` (messages perdus par le lien virtuel compris).
    pub envoyes: u64,
    /// `recevoir` a rendu `Ok`.
    pub recus: u64,
    /// `envoyer` a rendu `TropGrand`.
    pub trop_grands: u64,
    /// `envoyer` a rendu `Echeance` : la file est restée pleine.
    pub files_pleines: u64,
    /// Lien virtuel : messages acceptés puis perdus par tirage.
    pub perdus: u64,
    /// Toujours 0 dans ce paquet : réservé aux droits (MOD-30).
    pub refus: u64,
}

// Les structures ci-dessous portent des octets de message : volontairement sans `Debug`.

struct ExtMemoire {
    tx: mpsc::Sender<Vec<u8>>,
    rx: mpsc::Receiver<Vec<u8>>,
    taille_max: usize,
    cpt: CompteursLien,
}

struct Colis {
    envoye_a: Instant,
    octets: Vec<u8>,
}

struct ExtVirtuelle {
    tx: mpsc::Sender<Colis>,
    rx: mpsc::Receiver<Colis>,
    // Colis déjà retiré de la file, en attente de sa latence : gardé si `recevoir` est abandonné.
    retenu: Option<Colis>,
    taille_max: usize,
    latence: Duration,
    perte_pm: u16,
    alea: Generateur,
    cpt: CompteursLien,
}

enum Interne {
    Memoire(ExtMemoire),
    Virtuel(ExtVirtuelle),
}

/// Extrémité d'un lien : la poignée qu'un module recevra par `ModuleContext::lien` (D-05b).
/// Elle ne dit pas si le lien est en mémoire ou virtuel.
pub struct Lien {
    interne: Interne,
}

impl Lien {
    pub fn compteurs(&self) -> CompteursLien {
        match &self.interne {
            Interne::Memoire(e) => e.cpt,
            Interne::Virtuel(e) => e.cpt,
        }
    }
}

impl PointAcces for Lien {
    fn taille_max(&self) -> usize {
        match &self.interne {
            Interne::Memoire(e) => e.taille_max(),
            Interne::Virtuel(e) => e.taille_max(),
        }
    }

    async fn envoyer(&mut self, message: &[u8], echeance: Duration) -> Result<(), ErreurTransport> {
        match &mut self.interne {
            Interne::Memoire(e) => e.envoyer(message, echeance).await,
            Interne::Virtuel(e) => e.envoyer(message, echeance).await,
        }
    }

    async fn recevoir(&mut self, echeance: Duration) -> Result<Vec<u8>, ErreurTransport> {
        match &mut self.interne {
            Interne::Memoire(e) => e.recevoir(echeance).await,
            Interne::Virtuel(e) => e.recevoir(echeance).await,
        }
    }
}

// Les envois suivent tous le même ordre. Un refus (`TropGrand`, `Echeance`, `Ferme`) ne consomme aucun
// tirage : la suite des pertes ne dépend que des messages acceptés. La copie du message n'a lieu qu'une fois
// la place obtenue : un envoi refusé n'alloue rien. `reserve` est sûr à l'annulation : un `envoyer`
// abandonné n'a rien mis en file et ne touche aucun compteur. Une échéance nulle n'a pas de cas à part :
// `timeout` interroge `reserve` une fois avant de regarder l'horloge.

impl PointAcces for ExtMemoire {
    fn taille_max(&self) -> usize {
        self.taille_max
    }

    async fn envoyer(&mut self, message: &[u8], echeance: Duration) -> Result<(), ErreurTransport> {
        if message.len() > self.taille_max {
            self.cpt.trop_grands += 1;
            return Err(ErreurTransport::TropGrand);
        }
        match timeout(echeance, self.tx.reserve()).await {
            Err(_) => {
                self.cpt.files_pleines += 1;
                Err(ErreurTransport::Echeance)
            }
            Ok(Err(_)) => Err(ErreurTransport::Ferme),
            Ok(Ok(place)) => {
                // Aucun `.await` entre la place obtenue et le dépôt.
                place.send(message.to_vec());
                self.cpt.envoyes += 1;
                Ok(())
            }
        }
    }

    async fn recevoir(&mut self, echeance: Duration) -> Result<Vec<u8>, ErreurTransport> {
        // `recv` rend les messages restés en file avant `None` ; il est sûr à l'annulation.
        match timeout(echeance, self.rx.recv()).await {
            Ok(Some(m)) => {
                self.cpt.recus += 1;
                Ok(m)
            }
            Ok(None) => Err(ErreurTransport::Ferme),
            Err(_) => Err(ErreurTransport::Echeance),
        }
    }
}

impl PointAcces for ExtVirtuelle {
    fn taille_max(&self) -> usize {
        self.taille_max
    }

    async fn envoyer(&mut self, message: &[u8], echeance: Duration) -> Result<(), ErreurTransport> {
        if message.len() > self.taille_max {
            self.cpt.trop_grands += 1;
            return Err(ErreurTransport::TropGrand);
        }
        match timeout(echeance, self.tx.reserve()).await {
            Err(_) => {
                self.cpt.files_pleines += 1;
                Err(ErreurTransport::Echeance)
            }
            Ok(Err(_)) => Err(ErreurTransport::Ferme),
            Ok(Ok(place)) => {
                // Un tirage par message accepté, toujours, même si `perte_pm` vaut 0.
                if self.alea.tire(self.perte_pm) {
                    drop(place);
                    self.cpt.perdus += 1;
                } else {
                    place.send(Colis {
                        envoye_a: Instant::now(),
                        octets: message.to_vec(),
                    });
                }
                self.cpt.envoyes += 1;
                Ok(())
            }
        }
    }

    async fn recevoir(&mut self, echeance: Duration) -> Result<Vec<u8>, ErreurTransport> {
        let latence = self.latence;
        let attente = async {
            if self.retenu.is_none() {
                // Le colis est écrit dans `retenu` avant tout autre `.await`.
                match self.rx.recv().await {
                    Some(c) => self.retenu = Some(c),
                    None => return Err(ErreurTransport::Ferme),
                }
            }
            let Some(c) = &self.retenu else {
                return Err(ErreurTransport::Ferme);
            };
            // Pas d'addition `Instant + Duration` : `sleep` borne lui-même une durée énorme.
            // Pas de `sleep` si le reste est nul : un `sleep` peut rendre `Pending` (budget coopératif de tokio)
            // et faire expirer une échéance nulle alors qu'un message est prêt.
            let reste = latence.saturating_sub(c.envoye_a.elapsed());
            if !reste.is_zero() {
                sleep(reste).await;
            }
            Ok(())
        };
        match timeout(echeance, attente).await {
            Err(_) => Err(ErreurTransport::Echeance),
            Ok(Err(e)) => Err(e),
            Ok(Ok(())) => match self.retenu.take() {
                Some(c) => {
                    self.cpt.recus += 1;
                    Ok(c.octets)
                }
                None => Err(ErreurTransport::Ferme),
            },
        }
    }
}

fn controler_capacite(r: &ReglagesLien) -> Result<(), ErreurLien> {
    // Au-delà de `usize::MAX >> 3`, `mpsc::channel` paniquerait.
    if r.capacite == 0 || r.capacite > usize::MAX >> 3 {
        return Err(ErreurLien::Reglage("capacite"));
    }
    Ok(())
}

fn paire_memoire(r: ReglagesLien) -> (ExtMemoire, ExtMemoire) {
    let (tx_ab, rx_ab) = mpsc::channel(r.capacite);
    let (tx_ba, rx_ba) = mpsc::channel(r.capacite);
    let ext = |tx, rx| ExtMemoire {
        tx,
        rx,
        taille_max: r.taille_max,
        cpt: CompteursLien::default(),
    };
    (ext(tx_ab, rx_ba), ext(tx_ba, rx_ab))
}

fn paire_virtuelle(nom: &str, graine: u64, r: ReglagesLienVirtuel) -> (ExtVirtuelle, ExtVirtuelle) {
    let (tx_ab, rx_ab) = mpsc::channel(r.lien.capacite);
    let (tx_ba, rx_ba) = mpsc::channel(r.lien.capacite);
    // Une suite par extrémité : parler dans l'autre sens ne change pas les tirages d'un côté.
    let ext = |tx, rx, cote: u8| {
        let mut cle = nom.as_bytes().to_vec();
        cle.push(cote);
        ExtVirtuelle {
            tx,
            rx,
            retenu: None,
            taille_max: r.lien.taille_max,
            latence: r.latence,
            perte_pm: r.perte_pm,
            alea: Generateur(graine ^ fnv1a(&cle)),
            cpt: CompteursLien::default(),
        }
    };
    (ext(tx_ab, rx_ba, b'a'), ext(tx_ba, rx_ab, b'b'))
}

/// Lien en mémoire : deux extrémités, une file bornée par sens. Ce que l'une envoie, l'autre le reçoit.
/// Erreurs : `Reglage("capacite")`.
pub fn lien_memoire(reglages: ReglagesLien) -> Result<(Lien, Lien), ErreurLien> {
    controler_capacite(&reglages)?;
    let (a, b) = paire_memoire(reglages);
    Ok((
        Lien {
            interne: Interne::Memoire(a),
        },
        Lien {
            interne: Interne::Memoire(b),
        },
    ))
}

/// Lien virtuel de remplacement (MOD-32) : comme `lien_memoire`, avec latence et perte tirées d'une graine.
/// Même nom, même graine, mêmes réglages, mêmes appels, horloge en pause, un seul thread : mêmes messages
/// reçus aux mêmes instants. Rien n'est garanti en multi-thread.
/// Erreurs : `Reglage("capacite")`, `Reglage("perte_pm")`.
pub fn lien_virtuel(
    nom: &str,
    graine: u64,
    reglages: ReglagesLienVirtuel,
) -> Result<(Lien, Lien), ErreurLien> {
    controler_capacite(&reglages.lien)?;
    if reglages.perte_pm > 1000 {
        return Err(ErreurLien::Reglage("perte_pm"));
    }
    let (a, b) = paire_virtuelle(nom, graine, reglages);
    Ok((
        Lien {
            interne: Interne::Virtuel(a),
        },
        Lien {
            interne: Interne::Virtuel(b),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    type Res = Result<Vec<u8>, ErreurTransport>;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn reg(taille_max: usize, capacite: usize) -> ReglagesLien {
        ReglagesLien {
            taille_max,
            capacite,
        }
    }

    fn neutre(lien: ReglagesLien) -> ReglagesLienVirtuel {
        ReglagesLienVirtuel {
            lien,
            latence: Duration::ZERO,
            perte_pm: 0,
        }
    }

    fn virt(
        nom: &str,
        graine: u64,
        lien: ReglagesLien,
        latence: Duration,
        perte_pm: u16,
    ) -> (Lien, Lien) {
        let r = ReglagesLienVirtuel {
            lien,
            latence,
            perte_pm,
        };
        lien_virtuel(nom, graine, r).unwrap()
    }

    /// Un lien en mémoire et un lien virtuel neutre : le corps du test s'écrit une fois.
    fn paires(taille_max: usize, capacite: usize) -> Vec<(Lien, Lien)> {
        let r = reg(taille_max, capacite);
        vec![
            lien_memoire(r).unwrap(),
            lien_virtuel("t", 1, neutre(r)).unwrap(),
        ]
    }

    async fn envoi(a: &mut impl PointAcces, m: &[u8], e: Duration) -> Res {
        a.envoyer(m, e).await.map(|()| Vec::new())
    }

    async fn scenario(a: &mut impl PointAcces, b: &mut impl PointAcces) -> Vec<Res> {
        let mut v = vec![envoi(a, b"un", ms(5)).await, envoi(a, b"", ms(5)).await];
        v.push(envoi(a, &vec![0; a.taille_max() + 1], ms(5)).await);
        v.push(b.recevoir(ms(5)).await);
        v.push(b.recevoir(ms(5)).await);
        v.push(b.recevoir(ms(5)).await);
        v.push(envoi(b, b"retour", ms(5)).await);
        v.push(a.recevoir(ms(5)).await);
        v.push(envoi(a, b"x", ms(5)).await);
        v.push(envoi(a, b"y", ms(5)).await);
        v.push(envoi(a, b"z", ms(5)).await);
        v
    }

    #[tokio::test(start_paused = true)]
    async fn message_envoye_est_recu_a_l_identique() {
        for (mut a, mut b) in paires(8, 4) {
            for m in [&b"a"[..], b"bb", b"ccc"] {
                a.envoyer(m, ms(1)).await.unwrap();
            }
            for m in [&b"x"[..], b"yy"] {
                b.envoyer(m, ms(1)).await.unwrap();
            }
            for m in [&b"a"[..], b"bb", b"ccc"] {
                assert_eq!(b.recevoir(ms(1)).await.unwrap(), m);
            }
            for m in [&b"x"[..], b"yy"] {
                assert_eq!(a.recevoir(ms(1)).await.unwrap(), m);
            }
            let (ca, cb) = (a.compteurs(), b.compteurs());
            assert_eq!((ca.envoyes, ca.recus, cb.envoyes, cb.recus), (3, 2, 2, 3));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn message_vide_et_message_de_taille_max_passent() {
        for (mut a, mut b) in paires(4, 4) {
            a.envoyer(b"", ms(1)).await.unwrap();
            a.envoyer(b"abcd", ms(1)).await.unwrap();
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"");
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"abcd");
        }
        for (mut a, mut b) in paires(0, 2) {
            a.envoyer(b"", ms(1)).await.unwrap();
            assert_eq!(
                a.envoyer(b"x", ms(1)).await,
                Err(ErreurTransport::TropGrand)
            );
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn message_trop_grand_est_refuse() {
        for (mut a, mut b) in paires(4, 4) {
            let t0 = Instant::now();
            assert_eq!(
                a.envoyer(b"abcde", ms(50)).await,
                Err(ErreurTransport::TropGrand)
            );
            assert_eq!(t0.elapsed(), Duration::ZERO);
            let c = a.compteurs();
            assert_eq!((c.trop_grands, c.envoyes), (1, 0));
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recevoir_a_vide_rend_echeance_a_l_instant_exact() {
        for (_a, mut b) in paires(4, 4) {
            let t0 = Instant::now();
            assert_eq!(b.recevoir(ms(5)).await, Err(ErreurTransport::Echeance));
            assert_eq!(t0.elapsed(), ms(5));
            assert_eq!(b.compteurs(), CompteursLien::default());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn file_pleine_rend_echeance_et_compte() {
        for (mut a, mut b) in paires(4, 2) {
            a.envoyer(b"1", ms(5)).await.unwrap();
            a.envoyer(b"2", ms(5)).await.unwrap();
            let t0 = Instant::now();
            assert_eq!(a.envoyer(b"3", ms(7)).await, Err(ErreurTransport::Echeance));
            assert_eq!(t0.elapsed(), ms(7));
            let c = a.compteurs();
            assert_eq!((c.files_pleines, c.envoyes, c.refus), (1, 2, 0));
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"1");
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"2");
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn echeance_nulle_reussit_si_la_place_est_libre() {
        for (mut a, mut b) in paires(4, 1) {
            let t0 = Instant::now();
            assert_eq!(a.envoyer(b"1", Duration::ZERO).await, Ok(()));
            assert_eq!(
                a.envoyer(b"2", Duration::ZERO).await,
                Err(ErreurTransport::Echeance)
            );
            assert_eq!(b.recevoir(Duration::ZERO).await.unwrap(), b"1");
            assert_eq!(
                b.recevoir(Duration::ZERO).await,
                Err(ErreurTransport::Echeance)
            );
            assert_eq!(t0.elapsed(), Duration::ZERO);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn envoyer_attend_une_place_dans_son_echeance() {
        for (mut a, mut b) in paires(4, 1) {
            a.envoyer(b"1", ms(1)).await.unwrap();
            let t0 = Instant::now();
            let (r, ()) = tokio::join!(
                async {
                    let r = a.envoyer(b"2", ms(10)).await;
                    (r, t0.elapsed())
                },
                async {
                    sleep(ms(5)).await;
                    b.recevoir(ms(1)).await.unwrap();
                }
            );
            assert_eq!(r, (Ok(()), ms(5)));
            assert_eq!(a.compteurs().files_pleines, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn pair_lache_rend_ferme_a_l_envoi() {
        for (mut a, b) in paires(4, 1) {
            drop(b);
            let t0 = Instant::now();
            assert_eq!(a.envoyer(b"1", ms(50)).await, Err(ErreurTransport::Ferme));
            assert_eq!(t0.elapsed(), Duration::ZERO);
            assert_eq!(a.compteurs(), CompteursLien::default());
        }
        for (mut a, b) in paires(4, 1) {
            a.envoyer(b"1", ms(1)).await.unwrap();
            let t0 = Instant::now();
            let (r, ()) = tokio::join!(
                async {
                    let r = a.envoyer(b"2", ms(100)).await;
                    (r, t0.elapsed())
                },
                async {
                    sleep(ms(5)).await;
                    drop(b);
                }
            );
            assert_eq!(r, (Err(ErreurTransport::Ferme), ms(5)));
            let c = a.compteurs();
            assert_eq!((c.envoyes, c.files_pleines), (1, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn messages_en_file_sont_remis_avant_ferme() {
        for (mut a, mut b) in paires(4, 4) {
            a.envoyer(b"1", ms(1)).await.unwrap();
            a.envoyer(b"2", ms(1)).await.unwrap();
            drop(a);
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"1");
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"2");
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Ferme));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recevoir_abandonne_ne_perd_aucun_message() {
        for (mut a, mut b) in paires(4, 4) {
            tokio::select! {
                biased;
                _ = b.recevoir(ms(100)) => unreachable!(),
                _ = std::future::ready(()) => {}
            }
            a.envoyer(b"1", ms(1)).await.unwrap();
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"1");
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
            assert_eq!(b.compteurs().recus, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn envoyer_abandonne_n_envoie_rien() {
        for (mut a, mut b) in paires(4, 1) {
            a.envoyer(b"1", ms(1)).await.unwrap();
            tokio::select! {
                biased;
                _ = a.envoyer(b"2", ms(100)) => unreachable!(),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(b.recevoir(ms(1)).await.unwrap(), b"1");
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
            let c = a.compteurs();
            assert_eq!((c.envoyes, c.files_pleines), (1, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn les_deux_sens_sont_independants() {
        for (mut a, mut b) in paires(4, 1) {
            a.envoyer(b"1", ms(1)).await.unwrap();
            let t0 = Instant::now();
            b.envoyer(b"2", ms(1)).await.unwrap();
            assert_eq!(a.recevoir(ms(1)).await.unwrap(), b"2");
            assert_eq!(t0.elapsed(), Duration::ZERO);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deux_liens_sont_independants() {
        let (mut a1, b1) = lien_memoire(reg(4, 1)).unwrap();
        a1.envoyer(b"1", ms(1)).await.unwrap();
        assert_eq!(
            a1.envoyer(b"2", ms(1)).await,
            Err(ErreurTransport::Echeance)
        );
        drop(b1);
        assert_eq!(a1.envoyer(b"3", ms(1)).await, Err(ErreurTransport::Ferme));
        let (mut a2, mut b2) = lien_memoire(reg(4, 1)).unwrap();
        a2.envoyer(b"1", ms(1)).await.unwrap();
        assert_eq!(b2.recevoir(ms(1)).await.unwrap(), b"1");
    }

    #[test]
    fn reglages_invalides_sont_refuses() {
        let capa = Some(ErreurLien::Reglage("capacite"));
        for c in [0, usize::MAX] {
            assert_eq!(lien_memoire(reg(4, c)).err(), capa);
            assert_eq!(lien_virtuel("t", 1, neutre(reg(4, c))).err(), capa);
        }
        let mut r = neutre(reg(4, 1));
        r.perte_pm = 1001;
        assert_eq!(
            lien_virtuel("t", 1, r).err(),
            Some(ErreurLien::Reglage("perte_pm"))
        );
        r.lien.capacite = 0;
        assert_eq!(lien_virtuel("t", 1, r).err(), capa);
        r.lien.capacite = 1;
        r.perte_pm = 1000;
        assert!(lien_virtuel("t", 1, r).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn compteurs_suivent_chaque_issue() {
        for (mut a, mut b) in paires(2, 1) {
            let mut att = CompteursLien::default();
            assert_eq!(a.compteurs(), att);
            a.envoyer(b"1", ms(1)).await.unwrap();
            att.envoyes += 1;
            assert_eq!(a.compteurs(), att);
            assert_eq!(
                a.envoyer(b"123", ms(1)).await,
                Err(ErreurTransport::TropGrand)
            );
            att.trop_grands += 1;
            assert_eq!(a.compteurs(), att);
            assert_eq!(a.envoyer(b"2", ms(1)).await, Err(ErreurTransport::Echeance));
            att.files_pleines += 1;
            assert_eq!(a.compteurs(), att);
            let mut attb = CompteursLien::default();
            b.recevoir(ms(1)).await.unwrap();
            attb.recus += 1;
            assert_eq!(b.compteurs(), attb);
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
            assert_eq!(b.compteurs(), attb);
            drop(b);
            assert_eq!(a.envoyer(b"3", ms(1)).await, Err(ErreurTransport::Ferme));
            assert_eq!(a.compteurs(), att);
            assert_eq!(att.refus, 0);
        }
        for (a, mut b) in paires(2, 1) {
            drop(a);
            assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Ferme));
            assert_eq!(b.compteurs(), CompteursLien::default());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn echeance_nulle_ne_depend_pas_du_budget_cooperatif() {
        for (mut a, mut b) in paires(4, 1) {
            for i in 0..300u32 {
                a.envoyer(&i.to_be_bytes(), Duration::ZERO).await.unwrap();
                assert_eq!(b.recevoir(Duration::ZERO).await.unwrap(), i.to_be_bytes());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recevoir_virtuel_abandonne_de_l_exterieur_garde_le_colis() {
        let (mut a, mut b) = virt("t", 1, reg(4, 4), ms(10), 0);
        let t0 = Instant::now();
        a.envoyer(b"1", ms(1)).await.unwrap();
        tokio::select! {
            biased;
            _ = b.recevoir(ms(1000)) => unreachable!(),
            _ = sleep(ms(4)) => {}
        }
        assert_eq!(t0.elapsed(), ms(4));
        assert_eq!(b.recevoir(ms(1000)).await.unwrap(), b"1");
        assert_eq!(t0.elapsed(), ms(10));
        assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
        assert_eq!(b.compteurs().recus, 1);
    }

    #[test]
    fn lien_est_send_et_static() {
        fn exige<T: Send + 'static>() {}
        exige::<Lien>();
    }

    #[test]
    fn erreurs_s_affichent_sans_contenu() {
        let t = ErreurLien::Reglage("capacite").to_string();
        assert!(t.contains("capacite"));
        // Les quatre `ErreurTransport` sont vérifiées dans `fluxrust-core`.
    }

    #[tokio::test(start_paused = true)]
    async fn latence_retarde_la_remise_exactement() {
        let (mut a, mut b) = virt("t", 1, reg(4, 4), ms(10), 0);
        let t0 = Instant::now();
        a.envoyer(b"1", ms(1)).await.unwrap();
        sleep(ms(3)).await;
        a.envoyer(b"2", ms(1)).await.unwrap();
        assert_eq!(b.recevoir(ms(1000)).await.unwrap(), b"1");
        assert_eq!(t0.elapsed(), ms(10));
        assert_eq!(b.recevoir(ms(1000)).await.unwrap(), b"2");
        assert_eq!(t0.elapsed(), ms(13));
    }

    #[tokio::test(start_paused = true)]
    async fn message_en_latence_survit_a_une_echeance() {
        let (mut a, mut b) = virt("t", 1, reg(4, 4), ms(10), 0);
        let t0 = Instant::now();
        a.envoyer(b"1", ms(1)).await.unwrap();
        assert_eq!(b.recevoir(ms(4)).await, Err(ErreurTransport::Echeance));
        assert_eq!(t0.elapsed(), ms(4));
        assert_eq!(b.recevoir(ms(1000)).await.unwrap(), b"1");
        assert_eq!(t0.elapsed(), ms(10));
        assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
        assert_eq!(b.compteurs().recus, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn messages_en_latence_sont_remis_apres_la_fermeture() {
        let (mut a, mut b) = virt("t", 1, reg(4, 4), ms(10), 0);
        let t0 = Instant::now();
        a.envoyer(b"1", ms(1)).await.unwrap();
        drop(a);
        assert_eq!(b.recevoir(ms(1000)).await.unwrap(), b"1");
        assert_eq!(t0.elapsed(), ms(10));
        assert_eq!(b.recevoir(ms(1000)).await, Err(ErreurTransport::Ferme));
    }

    #[tokio::test(start_paused = true)]
    async fn perte_totale_ne_remet_rien() {
        let (mut a, mut b) = virt("t", 1, reg(4, 1), Duration::ZERO, 1000);
        for _ in 0..11 {
            assert_eq!(a.envoyer(b"1", ms(1)).await, Ok(()));
        }
        let c = a.compteurs();
        assert_eq!((c.envoyes, c.perdus), (11, 11));
        assert_eq!(b.recevoir(ms(1)).await, Err(ErreurTransport::Echeance));
    }

    /// Envoie 200 messages numérotés (un par un, file vidée à chaque fois), perte 300 pour mille.
    /// `refus` : intercale des `TropGrand` et des `Echeance` de file pleine. `retour` : le pair parle aussi.
    /// Rend les numéros reçus par le pair, ceux reçus par l'émetteur, et les compteurs de l'émetteur.
    async fn suite(
        nom: &str,
        graine: u64,
        refus: bool,
        retour: bool,
    ) -> (Vec<u32>, Vec<u32>, CompteursLien) {
        let (mut a, mut b) = virt(nom, graine, reg(8, 1), Duration::ZERO, 300);
        let (mut vus_b, mut vus_a) = (Vec::new(), Vec::new());
        for i in 0..200u32 {
            let avant = a.compteurs().perdus;
            a.envoyer(&i.to_be_bytes(), ms(1)).await.unwrap();
            if refus {
                assert_eq!(
                    a.envoyer(&[0; 9], ms(1)).await,
                    Err(ErreurTransport::TropGrand)
                );
                if a.compteurs().perdus == avant {
                    assert_eq!(
                        a.envoyer(b"x", Duration::ZERO).await,
                        Err(ErreurTransport::Echeance)
                    );
                }
            }
            if retour {
                b.envoyer(&i.to_be_bytes(), ms(1)).await.unwrap();
            }
            while let Ok(m) = b.recevoir(ms(1)).await {
                vus_b.push(u32::from_be_bytes(m.try_into().unwrap()));
            }
            while let Ok(m) = a.recevoir(ms(1)).await {
                vus_a.push(u32::from_be_bytes(m.try_into().unwrap()));
            }
        }
        (vus_b, vus_a, a.compteurs())
    }

    #[tokio::test(start_paused = true)]
    async fn meme_graine_meme_suite_de_pertes() {
        let (r1, _, c1) = suite("t", 7, false, false).await;
        let (r2, _, c2) = suite("t", 7, false, false).await;
        assert_eq!(r1, r2);
        assert_eq!(c1, c2);
        assert!(c1.perdus > 0 && !r1.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn graine_ou_nom_different_suite_differente() {
        let (base, _, _) = suite("t", 7, false, false).await;
        assert_ne!(base, suite("t", 8, false, false).await.0);
        assert_ne!(base, suite("u", 7, false, false).await.0);
    }

    #[tokio::test(start_paused = true)]
    async fn les_deux_cotes_tirent_des_suites_distinctes() {
        let (seul, _, _) = suite("t", 7, false, false).await;
        let (ab, ba, _) = suite("t", 7, false, true).await;
        assert_ne!(ab, ba);
        assert_eq!(ab, seul);
    }

    #[tokio::test(start_paused = true)]
    async fn un_refus_ne_consomme_pas_de_tirage() {
        let (sans, _, _) = suite("t", 7, false, false).await;
        let (avec, _, c) = suite("t", 7, true, false).await;
        assert_eq!(sans, avec);
        assert!(c.trop_grands == 200 && c.files_pleines > 0);
    }

    #[tokio::test(start_paused = true)]
    async fn meme_scenario_sur_les_deux_implementations() {
        let r = reg(4, 2);
        let (mut a, mut b) = paire_memoire(r);
        let s1 = scenario(&mut a, &mut b).await;
        let (mut a, mut b) = paire_virtuelle("t", 1, neutre(r));
        let s2 = scenario(&mut a, &mut b).await;
        let (mut a, mut b) = lien_memoire(r).unwrap();
        let s3 = scenario(&mut a, &mut b).await;
        let (mut a, mut b) = lien_virtuel("t", 1, neutre(r)).unwrap();
        let s4 = scenario(&mut a, &mut b).await;
        assert_eq!(s1, s2);
        assert_eq!(s1, s3);
        assert_eq!(s1, s4);
        assert_eq!(s1[3], Ok(b"un".to_vec()));
        assert_eq!(s1[10], Err(ErreurTransport::Echeance));
    }
}
