//! Types et contrats partagés. Aucun module métier ni pilote n'est ici.

use async_trait::async_trait;

/// Erreur d'un pilote. Renvoyée en `Result`, jamais en `panic!`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DriverError {
    /// Le périphérique a disparu ou refuse la communication (reconnexion possible).
    Disconnected,
    /// Trame ou configuration invalide.
    Invalid(&'static str),
    /// Délai dépassé.
    Timeout,
}

impl std::fmt::Display for DriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disconnected => write!(f, "périphérique déconnecté"),
            Self::Invalid(raison) => write!(f, "invalide : {raison}"),
            Self::Timeout => write!(f, "délai dépassé"),
        }
    }
}

impl std::error::Error for DriverError {}

/// Trame CAN validée. Construire uniquement via [`CanFrame::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanFrame {
    id: u32,
    extended: bool,
    data: Vec<u8>,
}

impl CanFrame {
    /// ID standard : 11 bits. ID étendu : 29 bits. Données : ≤ 8 octets (CAN classique).
    pub fn new(id: u32, extended: bool, data: &[u8]) -> Result<Self, DriverError> {
        let max_id = if extended { 0x1FFF_FFFF } else { 0x7FF };
        if id > max_id {
            return Err(DriverError::Invalid("id CAN hors plage"));
        }
        if data.len() > 8 {
            return Err(DriverError::Invalid("plus de 8 octets (CAN classique)"));
        }
        Ok(Self {
            id,
            extended,
            data: data.to_vec(),
        })
    }

    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn is_extended(&self) -> bool {
        self.extended
    }
    pub fn data(&self) -> &[u8] {
        &self.data
    }
}

/// Contrat que chaque pilote CAN implémente.
#[async_trait]
pub trait CanDriver: Send {
    async fn open(&mut self, bus: &str) -> Result<(), DriverError>;
    async fn send(&mut self, frame: CanFrame) -> Result<(), DriverError>;
    async fn recv(&mut self) -> Result<CanFrame, DriverError>;
    async fn close(&mut self);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejette_id_et_longueur_invalides() {
        assert!(CanFrame::new(0x800, false, &[]).is_err());
        assert!(CanFrame::new(0x800, true, &[]).is_ok());
        assert!(CanFrame::new(0x1FFF_FFFF, true, &[]).is_ok());
        assert!(CanFrame::new(0x2000_0000, true, &[]).is_err());
        assert!(CanFrame::new(0x1, false, &[0; 9]).is_err());
        assert!(CanFrame::new(0x1, false, &[0; 8]).is_ok());
    }
}
