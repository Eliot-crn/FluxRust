//! Binaire : assemble les modules et les relance s'ils tombent.

use std::time::{Duration, Instant};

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
    F: Fn() -> Fut + Copy + Send + 'static,
    Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    let mut attente = Duration::from_millis(100);
    loop {
        let debut = Instant::now();
        // Une panique dans la tâche devient une erreur de JoinHandle : le processus reste debout.
        match tokio::spawn(async move { lancer().await }).await {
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

    #[tokio::test]
    async fn relance_apres_erreur() {
        let debut = Instant::now();
        superviser("test-erreur", corps_qui_echoue).await;
        assert_eq!(APPELS_ERREUR.load(Ordering::SeqCst), 2);
        assert!(debut.elapsed() >= Duration::from_millis(100));
    }
}
