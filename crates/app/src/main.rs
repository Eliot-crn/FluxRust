//! Binaire : assemble les modules et les relance s'ils tombent.

use std::time::Duration;
use tokio::time::Instant;

/// Un module : une tâche qui peut échouer ou paniquer sans faire tomber les autres.
async fn module_exemple() -> Result<(), String> {
    // Remplacer par la vraie boucle du module (lecture bus, traitement…).
    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(())
}

/// Relance une tâche tant qu'elle n'a pas terminé normalement.
/// `lancer` est appelée dans la tâche isolée : une panique dans la fabrique ne tue pas le superviseur.
async fn superviser<F, Fut>(nom: &'static str, lancer: F)
where
    F: Fn() -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    let mut attente = Duration::from_millis(100);
    loop {
        let debut = Instant::now();
        // Une panique dans la tâche devient une erreur de JoinHandle : le processus reste debout.
        let relance = lancer.clone();
        match tokio::spawn(async move { relance().await }).await {
            Ok(Ok(())) => break,
            Ok(Err(e)) => eprintln!("[{nom}] erreur : {e}"),
            Err(e) => eprintln!("[{nom}] panique : {e}"),
        }
        // Un module qui a tourné longtemps repart vite au prochain incident.
        if debut.elapsed() > Duration::from_secs(60) {
            attente = Duration::from_millis(100);
        }
        tokio::time::sleep(attente).await;
        attente = (attente * 2).min(Duration::from_secs(30));
    }
}

#[tokio::main]
async fn main() {
    tokio::join!(superviser("exemple", module_exemple));
    println!("arrêt normal");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{ready, Ready};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    static APPELS_FABRIQUE: AtomicUsize = AtomicUsize::new(0);
    static APPELS_CORPS: AtomicUsize = AtomicUsize::new(0);

    /// La fabrique panique au premier appel, puis renvoie Ok.
    fn fabrique_qui_panique() -> Ready<Result<(), String>> {
        if APPELS_FABRIQUE.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("panique dans la fabrique");
        }
        ready(Ok(()))
    }

    /// Le corps panique au premier appel, puis renvoie Ok.
    async fn corps_qui_panique() -> Result<(), String> {
        if APPELS_CORPS.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("panique dans le corps");
        }
        Ok(())
    }

    #[tokio::test]
    async fn relance_apres_panique_de_la_fabrique() {
        superviser("test-fabrique", fabrique_qui_panique).await;
        assert_eq!(APPELS_FABRIQUE.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn relance_apres_panique_du_corps() {
        superviser("test-corps", corps_qui_panique).await;
        assert_eq!(APPELS_CORPS.load(Ordering::SeqCst), 2);
    }

    static APPELS_ERREUR: AtomicUsize = AtomicUsize::new(0);

    /// Le corps renvoie une erreur au premier appel, puis Ok.
    async fn corps_qui_echoue() -> Result<(), String> {
        if APPELS_ERREUR.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err("erreur au premier appel".into());
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn relance_apres_erreur() {
        let debut = Instant::now();
        superviser("test-erreur", corps_qui_echoue).await;
        assert_eq!(APPELS_ERREUR.load(Ordering::SeqCst), 2);
        assert!(debut.elapsed() >= Duration::from_millis(100));
    }

    /// Le motif du README : un module supervisé capture un clone de l'émetteur et publie.
    #[tokio::test]
    async fn module_publie_dans_un_flux_capture() {
        let (tx, mut lecteur) = apprusttype_core::canal::<u32>(8);
        superviser("test-flux", move || {
            let tx = tx.clone();
            async move {
                let _ = tx.send(7);
                Ok(())
            }
        })
        .await;
        assert_eq!(lecteur.recv().await, Ok(7));
    }

    /// Après une longue marche (plus de 60 s), le prochain incident repart à 100 ms,
    /// même si les échecs précédents avaient fait monter l'attente.
    #[tokio::test(start_paused = true)]
    async fn attente_repart_a_100ms_apres_une_longue_marche() {
        let journal = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let appels = journal.clone();
        superviser("test-reset", move || {
            let appels = appels.clone();
            async move {
                let n = {
                    let mut v = appels.lock().unwrap();
                    v.push(Instant::now());
                    v.len()
                };
                let issue: Result<(), String> = match n {
                    // 3 échecs rapides : l'attente monte jusqu'à 800 ms.
                    1..=3 => Err("panne rapide".to_string()),
                    // Une longue marche de 61 s, puis un échec.
                    4 => {
                        tokio::time::sleep(Duration::from_secs(61)).await;
                        Err("panne après 61 s".to_string())
                    }
                    _ => Ok(()),
                };
                issue
            }
        })
        .await;
        let t = journal.lock().unwrap();
        assert_eq!(t.len(), 5);
        // Entre la fin de l'appel 4 (début + 61 s) et le début de l'appel 5 : 100 ms.
        assert_eq!(
            t[4] - t[3] - Duration::from_secs(61),
            Duration::from_millis(100)
        );
    }

    /// Les échecs rapides doublent l'attente, puis elle plafonne à 30 s.
    #[tokio::test(start_paused = true)]
    async fn attente_plafonnee_a_30s() {
        let journal = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let appels = journal.clone();
        superviser("test-plafond", move || {
            let appels = appels.clone();
            async move {
                let n = {
                    let mut v = appels.lock().unwrap();
                    v.push(Instant::now());
                    v.len()
                };
                let issue: Result<(), String> = if n <= 11 {
                    Err("panne rapide".to_string())
                } else {
                    Ok(())
                };
                issue
            }
        })
        .await;
        let t = journal.lock().unwrap();
        assert_eq!(t.len(), 12);
        // Attentes : 100, 200, 400… ms ; après l'appel 9 : 25,6 s ; ensuite plafond à 30 s.
        assert_eq!(t[9] - t[8], Duration::from_millis(25_600));
        assert_eq!(t[10] - t[9], Duration::from_secs(30));
        assert_eq!(t[11] - t[10], Duration::from_secs(30));
    }
}
