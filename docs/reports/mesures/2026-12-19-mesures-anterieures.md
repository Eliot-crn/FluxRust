# Mesures antérieures à la phase D

> Mesures du banc externe et de l'ancien code, non refaites.

- Statut : relevés datés, recopiés mot pour mot depuis `README.md` (« Chiffres mesurés », « Valeurs testées », « Notes mesurées dans le banc externe ») et `readmeIA.md` (§10, §11) avant leur mise à plat (D-10, A6). Aucune de ces valeurs n'a été refaite ni reproduite : voir `docs/reports/PHASE_A_BASELINE.md` §1 (lignes « Mesures `vcan0` / SocketCAN du README » et « Mesures journal du README »).
- Date des relevés : 19/12/2026 pour ceux qui portent une date ; les autres n'en portent pas (entrés dans le dépôt le 19/12/2026, commits `382a299` et `23e43ed`). Le banc `FluxRust_tests_limites/banc` est hors de ce dépôt.
- Ce ne sont pas des cibles (Q-43, OWN-08) ni des mesures du code actuel. Aucune mesure du code actuel à ce jour.
- Les renvois internes des textes recopiés (« Valeurs testées », « §11 », « README ») visent ce fichier.

## A. Chiffres mesurés du journal (ancien README, section « Enregistrer, rejouer, handshake »)

Chiffres mesurés (poste Linux, valables sur ce poste seulement) :
- `enregistrer` : ≈ 5 100 trames/s en débit soutenu (1 M de trames en 195 s). Tenu 2 000 trames/s pendant 30 min sans perte. Un bus CAN chargé peut dépasser ce débit.
- `enregistrer` en rafale avec une file de 256 : 256 trames écrites sur 300 000 envoyées. Les trames en excès sont perdues sans erreur. Dimensionner la file selon la rafale attendue.
- Durabilité : `synchronous = FULL` est 51 fois plus lent que `NORMAL` (46,8 s contre 0,91 s pour 204 800 lignes). `NORMAL` en WAL peut perdre les derniers lots après une coupure de courant. Le choix retenu reste `FULL`.
- `rejouer` : ≈ 0,6 M trames/s ; hausse de mémoire de 2 Mo pour 1 M de lignes.
- Handshake : capacité 8 192 avec 2 000 échanges simultanés, aucun échec. Capacité 16 : 72 % de `Delai`.

## B. Valeurs testées sur `vcan0` (ancien README, section « Valeurs testées »)

Mesures sur `vcan0`, bus CAN virtuel du noyau Linux, sur un seul poste (Arch Linux, noyau 7.x, `rmem_default` 212 992 octets, `rmem_max` 4 194 304 octets). Elles valent pour ce poste seulement. Le banc de test est hors de ce dépôt (`FluxRust_tests_limites/banc`). Les tests dépendent du matériel, donc ne pas comparer ces chiffres à un bus réel sans les refaire.

| Test | Réglage | Résultat mesuré |
|---|---|---|
| Aller-retour standard et étendu | — | OK |
| Bus silencieux | délai de `recv` | le délai est respecté |
| Charge : 50 000 trames de 1 octet, vitesse maximale | `SO_RCVBUF` par défaut | 48 895, 50 000, 37 885 et 47 932 reçues selon le lancement : 0 à 24 % perdues (4 lancements) |
| Charge : 50 000 trames de 1 octet, vitesse maximale | `SO_RCVBUF` 4 Mio | 50 000 sur 50 000, 0 perte (8 lancements sur 8) |
| Charge : 50 000 trames de 8 octets, plafond 10 Mbit/s | `SO_RCVBUF` par défaut | 42 579, 44 693, 43 853, 46 858 et 45 420 reçues : 6 à 15 % perdues (5 lancements). Le plafond seul ne suffit pas |
| Charge : 50 000 trames de 8 octets, plafond 10 Mbit/s | `SO_RCVBUF` 4 Mio | 50 000 sur 50 000, 0 perte (5 lancements sur 5). Émission en 556 ms, contre 555 ms attendues à 10 Mbit/s |
| Enregistrer puis rejouer sur le bus réel | `SO_RCVBUF` 4 Mio | 2 000 enregistrées sur 2 000, 2 000 rejouées sur 2 000, même ordre |
| Panne du bus (interface coupée) | délai de vérification 200 ms | `Disconnected` détecté après 7,04 s (mesure du 19/12). Une mesure antérieure donnait 3,8 s : la différence n'est pas expliquée |

Reproduire dans le banc externe, hors dépôt (`vcan0` demande les droits root pour sa création, pas pour le test) :

```
sudo sh banc/scripts/vcan_up.sh
cargo test --release --test pilote_vcan -- --ignored --test-threads=1
```

Le test de panne coupe l'interface avec `sudo` et n'est pas lancé par la commande ci-dessus.

## C. Notes mesurées dans le banc externe (ancien README, section « Pilotes d'interface CAN »)

Notes mesurées dans le banc externe (faits utiles, pas une recette du dépôt) :

- Le noyau ne signale pas une interface CAN passée à l'état down à une socket brute en lecture : `recv` reste bloqué. Le banc vérifie l'état de l'interface (`IFF_UP`) pendant les attentes. Mesuré sur `vcan0` : coupure détectée en 3,8 s, reconnexion correcte.
- Une file de réception du noyau peut déborder, sans erreur signalée. Mesuré sur `vcan0` : sans réglage, de 0 à 24 % des trames perdues à vitesse maximale, et de 6 à 15 % à 10 Mbit/s (voir « Valeurs testées »). Limiter le débit ne suffit pas. Avec `SO_RCVBUF` à 4 Mio, aucune perte dans les deux cas. Le noyau plafonne `SO_RCVBUF` à `net.core.rmem_max` (4 Mio sur le poste de test). Le pilote du banc fixe la valeur à l'ouverture (`banc/src/socketcan.rs`).

## D. Ancien `readmeIA.md` §11 « Valeurs testées (vcan0, un seul poste) »

- Charge, trames de 1 octet, vitesse maximale, 50 000 trames : défaut noyau 0 à 24 % perdues (4 lancements) ; `SO_RCVBUF` 4 Mio 0 perte (8/8).
- Charge, trames de 8 octets, plafond 10 Mbit/s : défaut noyau 6 à 15 % perdues (5/5) ; `SO_RCVBUF` 4 Mio 0 perte (5/5), émission en 556 ms (555 ms attendues).
- Aller-retour standard et étendu OK ; bus silencieux respecte le délai ; enregistrer puis rejouer : 2 000 sur 2 000, même ordre.
- Panne : `Disconnected` après 7,04 s (mesure du 19/12, non relancée ; une mesure antérieure donnait 3,8 s, non expliqué).
- `rmem_default` 212 992 octets, `rmem_max` 4 194 304 octets sur ce poste. Les chiffres ne valent pas pour un bus réel.

## E. Ancien `readmeIA.md` §10 « Historique utile »

Audit fait (10 points) et corrigés : `/donnees` ignoré ; enregistrement par lots en transaction ; `busy_timeout` 5 s ; rejeu en lecture seule ; `signaler_pertes` ; handshake écho ; tests ajoutés.
Pertes de trames sur vcan : réglées dans le pilote du banc par `SO_RCVBUF` 4 Mio ; le test de charge plafonne l'émission à 10 Mbit/s. Valeurs dans §11 et dans README « Valeurs testées ».

## F. Prérequis du banc externe (ancien README, section « Prérequis »)

Le banc externe SocketCAN, hors dépôt, demande en plus la capacité `CAP_NET_RAW` ou l'appartenance au groupe adapté.
