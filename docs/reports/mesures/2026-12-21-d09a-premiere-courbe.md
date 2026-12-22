# D-09a — outillage de mesure et première courbe

- **Statut : Mesuré, non validé. Première campagne, machine non isolée.**
- Date : 21/12/2026. Tâche D-09a, niveau d'audit 1. Branche `test/mesures-d09a`, base `01f5fa7` (D-08d, pas encore fusionné).
- Sortie brute : [`2026-12-21-d09a-sortie-brute.txt`](2026-12-21-d09a-sortie-brute.txt). Les tableaux en sont tirés ; rien n'y est retouché. Un ajout manuel y figure, signalé comme tel (processeur, §1).
- **Ces chiffres ne valent que pour ce poste, ce commit et des bus en mémoire. Aucun n'est une cible.**
- **La machine était partagée avec d'autres agents pendant toute la campagne** (charge 8 à 12 pour 8 cœurs logiques, voir §1) : les chiffres sont bruités, et les écarts d'une répétition à l'autre en portent la trace. Le propriétaire relancera la campagne au calme ; ce rapport sera alors à refaire.

## 1. Conditions

| Champ (`DEMONSTRATOR_AND_BENCHMARKS.md` §2) | Valeur relevée |
|---|---|
| Processeur et mémoire | AMD Ryzen 5 3500U (4 cœurs, 2 fils par cœur, 8 processeurs logiques), 1,4 à 3,7 GHz ; `MemTotal` 13 207 372 kB, `MemAvailable` 10 436 380 kB au départ |
| Système et noyau | Linux 7.3.4-3-MANJARO x86_64 |
| Version de Rust | `rustc 1.100.1 (20ddd0171 2026-11-25)`, `cargo 1.100.1` |
| Commit et état de l'arbre | `01f5fa7` ; fichiers non suivis : `crates/app/tests/`, `docs/reports/mesures/` (aucun fichier suivi modifié) |
| Profil de compilation | `--release`, profil par défaut de cargo, aucune section `[profile]` ajoutée ; `debug_assertions=false` (ligne `m0_environnement`) |
| Backend virtuel et réglages | `ReseauVirtuel` : `ReglagesVirtuels::neutres(1024, false)` (latence, gigue, pertes, duplication, réordonnancement, altération : zéro ; capacité de file de nœud 1 024 ; classique). Liens en mémoire (`lien_memoire`, `GenreLien::Memoire`). Aucun pilote, aucun port. |
| Configuration des bus | Un bus classique `mesure` par point : `capacite_emission` 16, `delai_frein` nul (10 s pour M2), `attente_reconnexion` 100 ms, `seuil_degrade` 3 ; abonné d'identité 2, émetteur d'identité 1 ; trame `0x100`, identifiant standard, 8 octets utiles sauf mention |
| Graine | 1 (réseaux neutres : elle ne tire rien, elle est imprimée par `m0_environnement`) |
| Commande exacte | voir ci-dessous |

Commandes (depuis la racine du worktree, `TMPDIR` et `CARGO_TARGET_DIR` fixés par la consigne de la tâche : `TMPDIR=.../adr5/t-d09a/tmp`, `CARGO_TARGET_DIR=.../adr5/t-d09a/target`) :

```
cargo test -p fluxrust --release --locked --offline --test mesures --no-run
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --test-threads=1 --skip m5_registre_profondeur_limite     # deux passes
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m5_registre_profondeur_limite
```

Durées : compilation 6 s (déjà compilée) ; passe 1 : 359 s ; passe 2 : 357 s ; M5b : 7 s (fin par signal). Le script qui a enchaîné les commandes n'est pas livré : seules les commandes ci-dessus comptent.

Compléments (6.1) :

- Système de fichiers de `CARGO_TARGET_DIR` (donc de `CARGO_TARGET_TMPDIR`) : `btrfs`, `/dev/nvme0n1p2`, disque Netac G932E 256G, `ROTA` 0 (NVMe). Cette cible est hors du worktree (`.../adr5/t-d09a/target`), sur le même volume `/home`.
- Gouverneur : `schedutil`. Facteur de fréquence relevé après coup : 53 % puis 60 %.
- Fils du runtime des essais `multi_thread` : 8 (`available_parallelism=8`, ligne `m0_environnement`).
- Charge (`uptime`, moyennes sur 1, 5, 15 minutes) : avant 11,32 / 11,85 / 10,73 ; après la passe 1 : 10,50 / 10,44 / 10,40 ; après la passe 2 : 8,40 / 9,17 / 9,84 ; après M5b : 8,34 / 9,13 / 9,82. Au départ, deux processus d'autres worktrees consommaient environ 186 % et 47 % d'un cœur (`ps`, dans la sortie brute). Aucun réglage du poste n'a été changé.
- Le filtre `lscpu | grep 'Model name'` de 6.1 n'a rien trouvé (sortie en français) : le modèle du processeur vient d'un ajout manuel en fin de sortie brute (`LC_ALL=C lscpu`).
- `VmHWM` est la crête du processus d'essai entier, cumulée d'une mesure à la suivante et lue de façon approchée (elle peut baisser de quelques centaines de kilo-octets d'une lecture à l'autre ; exemple de la sortie brute, passe 1 : 26 755 072 puis 26 214 400). Crête de la passe 1 : 26 755 072 octets ; de la passe 2 : 32 362 496 octets.

## 2. Méthode

1. Un seul fichier d'essais, `crates/app/tests/mesures.rs`, bibliothèque standard seule ; aucune dépendance ajoutée (`Cargo.lock` intact, aucun outil de mesure ni d'histogramme dans le dépôt) ; aucun fichier sous `crates/*/src` ni `packs/` modifié.
2. Chaque mesure est un essai `#[ignore]` qui refuse de tourner si `debug_assertions` est actif ; `--test-threads=1`, une mesure à la fois ; runtime `multi_thread` sans réglage.
3. Montage neuf par point (réseau, `Fabric`, bus, abonnement) : aucun état ne passe d'un point au suivant.
4. Latence (A6) : l'instant d'envoi (nanosecondes depuis un `Instant` de base du processus, 8 octets petit-boutistes) voyage dans la charge ; le lecteur calcule l'écart à la réception. Elle est comptée depuis l'envoi réel.
5. Centiles (A7) : rang le plus proche, `ceil(p × n / 100)`, sur l'échantillon complet trié ; p50, p95, p99, maximum, `n`. Aucun échantillonnage.
6. Débit offert (M1) : un `tokio::time::interval` d'une milliseconde, `offert / 1000` émissions par tic ; échéance d'une seconde par émission. Débit obtenu : émissions acceptées par seconde (émission), `recues` du bus par seconde (réception), émissions acceptées par seconde en boucle fermée (capacité).
7. Paliers (A8) : débit offert doublé depuis 1 000 trames par seconde ; arrêt au premier palier dont la médiane du débit obtenu passe sous 90 % de l'offert, ou après 16 paliers. Cette règle est celle de l'outil, pas un seuil du produit.
8. Répétitions (A9) : 3 par point, présentées en minimum / médiane / maximum. Un échauffement non compté précède chaque série (voir les écarts du §8 de la remise : sa forme a été choisie par le rédacteur).
9. Fin d'un point M1 : l'émetteur s'arrête, `Fabric::arreter`, l'abonné lit jusqu'à la fin de son abonnement (`Ferme` sur tous les points). Contrôle sur les 138 points de M1 : `emises + recues du bus − (livrées + perdues)` vaut 0 partout, aucune émission refusée, aucun drainage de réception en échec.
10. Enregistreur (A10, A11) : `journal::enregistrer_bus`, fin par l'arrêt de la `Fabric` (`Ferme`), base sous `CARGO_TARGET_TMPDIR`, dossier créé puis effacé par l'essai ; `target/tmp` est vide après la campagne.

Entrées de mesure (ni cibles, ni seuils) : `PALIER_DEPART` 1 000 trames par seconde, `PALIERS_MAX` 16, `DUREE_PALIER` 1 s, `REPETITIONS` 3, `LIMITE_MESURE` 120 s ; capacité de file de nœud du réseau 1 024 ; abonné d'émission et de réception de capacité 1 024 ; échéance d'émission 1 s (30 s pour M2) ; échéance d'un appel de lien 1 s ; réglages de durée de la chaîne Pico repris de `main.rs` (échéances de 1 s, 500 ms, 100 ms, 500 ms, requête 5 s). `size_of::<CanFrame>()` = 76 octets.

Lecture des tableaux : chaque cellule est « minimum / médiane / maximum » des répétitions (une seule valeur quand il n'y en a qu'une) ; deux lignes par point, une par passe. Durées en nanosecondes (`_ns`), débits par seconde (`_par_s`), tailles en octets.

## 3. Première courbe (M1, émission : `m1_bus_emission_par_paliers`)

Un émetteur du bus (identité 1), un abonné de télémétrie de capacité 1 024 (identité 2), trame de 8 octets. L'outil s'est arrêté au palier de 64 000 trames par seconde offertes (sa médiane obtenue est passée sous 90 % de l'offert dans les deux passes) : sept paliers par passe.

| offert_par_s | passe | n rép. | obtenu_par_s | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1 | 3 | 998 / 999 / 999 | 999 / 1 000 / 1 000 | 0 / 0 / 0 | 28 670 / 29 000 / 29 651 | 54 910 / 54 961 / 55 360 | 139 211 / 140 041 / 180 361 | 435 044 / 445 994 / 928 927 |
| 1000 | 2 | 3 | 998 / 999 / 999 | 999 / 1 000 / 1 000 | 0 / 0 / 0 | 28 220 / 29 490 / 30 910 | 49 210 / 49 620 / 59 280 | 61 850 / 91 921 / 230 992 | 539 554 / 1 083 928 / 1 317 289 |
| 2000 | 1 | 3 | 1 996 / 1 997 / 1 998 | 1 998 / 1 998 / 2 000 | 0 / 0 / 0 | 24 680 / 25 040 / 28 470 | 44 251 / 51 340 / 107 661 | 68 120 / 155 991 / 376 182 | 983 557 / 1 613 872 / 2 313 847 |
| 2000 | 2 | 3 | 1 997 / 1 998 / 1 998 | 1 998 / 1 999 / 2 000 | 0 / 0 / 0 | 24 830 / 24 970 / 25 160 | 44 950 / 45 060 / 47 940 | 76 390 / 88 071 / 112 941 | 435 613 / 1 046 437 / 1 103 978 |
| 4000 | 1 | 3 | 3 996 / 3 996 / 3 996 | 4 000 / 4 000 / 4 000 | 0 / 0 / 0 | 22 350 / 22 470 / 23 061 | 39 420 / 39 940 / 41 160 | 61 021 / 63 771 / 88 691 | 1 041 387 / 1 079 308 / 1 646 562 |
| 4000 | 2 | 3 | 3 994 / 3 995 / 3 998 | 3 996 / 3 996 / 3 999 | 0 / 0 / 0 | 22 220 / 22 730 / 23 060 | 38 970 / 39 120 / 40 540 | 53 270 / 68 230 / 70 930 | 986 707 / 1 005 087 / 1 326 629 |
| 8000 | 1 | 3 | 7 987 / 7 991 / 7 996 | 7 992 / 7 992 / 8 000 | 0 / 0 / 0 | 21 080 / 22 160 / 22 540 | 35 901 / 36 740 / 37 110 | 54 050 / 56 530 / 57 241 | 856 976 / 1 115 168 / 1 320 549 |
| 8000 | 2 | 3 | 7 990 / 7 991 / 7 998 | 7 992 / 7 992 / 7 999 | 0 / 0 / 0 | 22 050 / 22 370 / 22 411 | 37 261 / 37 351 / 37 610 | 57 681 / 59 041 / 59 620 | 990 957 / 1 237 448 / 1 931 204 |
| 16000 | 1 | 3 | 15 980 / 15 981 / 15 982 | 15 981 / 15 984 / 15 984 | 0 / 0 / 0 | 21 960 / 22 060 / 22 340 | 32 821 / 33 071 / 33 080 | 46 820 / 49 041 / 50 250 | 1 453 090 / 1 790 473 / 1 949 674 |
| 16000 | 2 | 3 | 15 977 / 15 983 / 15 994 | 15 984 / 15 995 / 16 000 | 0 / 0 / 0 | 18 960 / 22 030 / 22 060 | 31 880 / 32 450 / 39 250 | 46 260 / 48 180 / 161 981 | 1 225 769 / 1 461 320 / 2 131 706 |
| 32000 | 1 | 3 | 31 929 / 31 965 / 31 970 | 31 930 / 31 966 / 31 971 | 0 / 0 / 0 | 16 170 / 16 490 / 16 720 | 24 950 / 25 130 / 25 960 | 35 661 / 36 030 / 36 070 | 1 289 089 / 1 373 150 / 1 713 513 |
| 32000 | 2 | 3 | 30 506 / 31 937 / 31 967 | 30 507 / 31 938 / 32 000 | 0 / 0 / 0 | 16 620 / 17 410 / 18 340 | 25 790 / 38 940 / 42 961 | 36 570 / 69 831 / 87 111 | 1 711 212 / 1 894 934 / 2 285 796 |
| 64000 | 1 | 3 | 45 104 / 45 603 / 47 276 | 45 105 / 45 604 / 47 277 | 0 / 0 / 0 | 15 290 / 15 790 / 15 930 | 22 320 / 22 350 / 23 480 | 28 870 / 29 620 / 31 520 | 1 026 717 / 1 106 528 / 1 300 499 |
| 64000 | 2 | 3 | 38 387 / 41 995 / 44 161 | 38 396 / 42 039 / 44 184 | 0 / 0 / 0 | 15 670 / 16 320 / 17 260 | 23 690 / 25 711 / 34 641 | 32 190 / 34 850 / 56 450 | 1 374 750 / 1 968 204 / 1 968 344 |

## 4. Résultats

### 4.1 M1, réception (`m1_bus_reception_par_paliers`)

Les trames viennent d'un second nœud du réseau ; l'abonné est le même. Arrêt au palier de 512 000 offertes (dixième).

| offert_par_s | passe | n rép. | obtenu_par_s | reseau_saturees | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1 | 3 | 998 / 999 / 999 | 0 / 0 / 0 | 999 / 1 000 / 1 000 | 0 / 0 / 0 | 1 089 458 / 1 089 858 / 1 090 138 | 1 118 799 / 1 120 418 / 1 122 298 | 1 146 558 / 1 149 379 / 1 152 058 | 1 226 899 / 1 327 840 / 1 660 822 |
| 1000 | 2 | 3 | 998 / 998 / 999 | 0 / 0 / 0 | 999 / 999 / 1 000 | 0 / 0 / 0 | 1 089 628 / 1 090 868 / 1 100 048 | 1 127 828 / 1 128 839 / 1 229 739 | 1 166 208 / 1 203 129 / 1 938 994 | 1 739 422 / 2 969 311 / 3 712 076 |
| 2000 | 1 | 3 | 1 998 / 1 999 / 1 999 | 0 / 0 / 0 | 2 000 / 2 000 / 2 000 | 0 / 0 / 0 | 1 087 568 / 1 090 888 / 1 091 178 | 1 124 439 / 1 133 759 / 1 138 788 | 1 186 068 / 1 202 459 / 1 261 749 | 1 478 960 / 1 504 350 / 1 663 822 |
| 2000 | 2 | 3 | 1 997 / 1 997 / 1 997 | 0 / 0 / 0 | 1 998 / 1 998 / 1 998 | 0 / 0 / 0 | 1 089 058 / 1 089 238 / 1 090 608 | 1 130 688 / 1 130 838 / 1 135 988 | 1 176 289 / 1 179 809 / 1 196 629 | 1 398 890 / 1 492 870 / 1 656 832 |
| 4000 | 1 | 3 | 3 994 / 3 995 / 3 995 | 0 / 0 / 0 | 3 996 / 3 996 / 3 996 | 0 / 0 / 0 | 1 097 038 / 1 097 758 / 1 099 748 | 1 145 979 / 1 146 508 / 1 150 558 | 1 193 918 / 1 204 798 / 1 227 668 | 1 579 932 / 1 614 642 / 1 831 013 |
| 4000 | 2 | 3 | 3 994 / 3 995 / 3 999 | 0 / 0 / 0 | 3 996 / 3 996 / 4 000 | 0 / 0 / 0 | 1 099 908 / 1 099 958 / 1 102 888 | 1 150 508 / 1 183 988 / 1 184 039 | 1 205 108 / 1 531 500 / 1 708 902 | 1 475 310 / 2 973 772 / 3 237 723 |
| 8000 | 1 | 3 | 7 984 / 7 987 / 7 992 | 0 / 0 / 0 | 7 992 / 7 992 / 8 000 | 0 / 0 / 0 | 1 113 448 / 1 115 288 / 1 116 678 | 1 172 549 / 1 173 519 / 1 174 258 | 1 214 538 / 1 251 269 / 1 312 379 | 1 696 412 / 1 811 693 / 2 202 656 |
| 8000 | 2 | 3 | 7 989 / 7 992 / 7 994 | 0 / 0 / 0 | 7 992 / 8 000 / 8 000 | 0 / 0 / 0 | 1 118 598 / 1 123 799 / 1 147 178 | 1 191 649 / 1 193 469 / 1 376 570 | 1 323 110 / 1 411 440 / 2 357 417 | 2 160 705 / 2 452 108 / 4 098 999 |
| 16000 | 1 | 3 | 15 980 / 15 983 / 15 984 | 0 / 0 / 0 | 15 984 / 15 984 / 15 985 | 0 / 0 / 0 | 1 154 599 / 1 158 919 / 1 159 178 | 1 230 719 / 1 233 289 / 1 235 469 | 1 279 360 / 1 340 320 / 1 403 980 | 1 708 823 / 1 899 833 / 1 975 134 |
| 16000 | 2 | 3 | 15 977 / 15 982 / 15 987 | 0 / 0 / 0 | 15 978 / 15 984 / 16 000 | 0 / 0 / 0 | 1 149 168 / 1 149 568 / 1 160 768 | 1 216 949 / 1 224 918 / 1 250 099 | 1 258 529 / 1 260 149 / 1 291 119 | 1 293 739 / 1 622 871 / 1 688 022 |
| 32000 | 1 | 3 | 31 948 / 31 950 / 31 954 | 0 / 0 / 0 | 31 968 / 31 968 / 31 968 | 0 / 0 / 0 | 1 215 469 / 1 221 889 / 1 231 378 | 1 362 320 / 1 365 990 / 1 367 470 | 1 414 160 / 1 440 271 / 1 457 891 | 1 744 213 / 1 788 273 / 2 733 320 |
| 32000 | 2 | 3 | 31 960 / 31 963 / 31 973 | 0 / 0 / 0 | 31 968 / 32 000 / 32 000 | 0 / 0 / 0 | 1 211 959 / 1 216 069 / 1 222 159 | 1 335 310 / 1 348 309 / 1 351 780 | 1 395 020 / 1 397 150 / 1 398 120 | 1 439 610 / 1 649 122 / 1 908 474 |
| 64000 | 1 | 3 | 63 927 / 63 953 / 63 983 | 0 / 0 / 0 | 63 954 / 63 984 / 64 000 | 0 / 0 / 0 | 1 348 560 / 1 367 370 / 1 378 810 | 1 566 101 / 1 589 571 / 1 591 681 | 1 682 712 / 1 701 692 / 1 704 623 | 1 974 945 / 1 985 665 / 2 184 475 |
| 64000 | 2 | 3 | 63 914 / 63 928 / 63 979 | 0 / 0 / 0 | 63 936 / 63 936 / 64 000 | 0 / 0 / 0 | 1 349 629 / 1 358 000 / 1 358 469 | 1 573 961 / 1 579 131 / 1 615 531 | 1 728 472 / 1 754 922 / 1 862 943 | 2 231 516 / 2 255 266 / 3 174 652 |
| 128000 | 1 | 3 | 127 858 / 127 860 / 127 879 | 0 / 0 / 0 | 127 872 / 128 000 / 128 000 | 0 / 0 / 0 | 1 531 211 / 1 537 481 / 1 575 841 | 1 895 424 / 1 896 823 / 1 983 464 | 2 091 635 / 2 120 345 / 2 149 715 | 2 380 757 / 2 450 538 / 2 626 109 |
| 128000 | 2 | 3 | 127 820 / 127 864 / 127 943 | 0 / 0 / 0 | 127 872 / 128 000 / 128 000 | 0 / 0 / 0 | 1 517 810 / 1 541 831 / 1 546 601 | 1 911 794 / 1 955 124 / 1 959 154 | 2 099 465 / 2 173 776 / 2 208 506 | 2 502 478 / 2 798 720 / 2 835 780 |
| 256000 | 1 | 3 | 255 656 / 255 731 / 255 757 | 0 / 0 / 0 | 255 744 / 256 000 / 256 000 | 0 / 0 / 0 | 1 711 873 / 1 769 842 / 1 827 163 | 2 461 618 / 2 497 698 / 2 639 559 | 2 830 130 / 2 862 080 / 2 998 242 | 3 399 845 / 3 439 375 / 3 564 436 |
| 256000 | 2 | 3 | 255 748 / 255 752 / 255 872 | 0 / 0 / 0 | 255 753 / 255 873 / 256 000 | 0 / 0 / 0 | 1 779 333 / 1 795 683 / 1 814 333 | 2 497 878 / 2 510 768 / 2 596 818 | 2 866 641 / 2 868 050 / 2 989 341 | 3 384 764 / 3 418 945 / 3 598 626 |
| 512000 | 1 | 3 | 390 504 / 401 824 / 407 360 | 104 011 / 109 551 / 120 803 | 390 685 / 401 937 / 407 477 | 0 / 0 / 0 | 1 886 043 / 1 933 314 / 2 065 585 | 3 213 653 / 3 282 954 / 3 297 514 | 3 456 425 / 3 502 485 / 3 609 336 | 4 109 950 / 4 413 371 / 4 429 302 |
| 512000 | 2 | 3 | 371 644 / 377 151 / 394 355 | 116 920 / 134 346 / 140 158 | 371 842 / 377 152 / 394 568 | 0 / 0 / 0 | 2 010 515 / 2 193 176 / 2 276 396 | 3 241 333 / 3 305 334 / 3 381 934 | 3 503 945 / 3 534 275 / 3 633 616 | 4 213 400 / 4 489 012 / 4 703 943 |

### 4.2 M1, capacité de file de l'abonné (`m1_bus_capacite_de_file`)

Boucle fermée (une émission après l'autre, sans pause), 1 s par répétition. Le débit obtenu est celui de l'émetteur seul, abonné lisant en parallèle.

| capacite_abonne | passe | n rép. | obtenu_par_s | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| 16 | 1 | 3 | 37 351 / 39 291 / 47 313 | 37 320 / 39 210 / 47 314 | 0 / 32 / 82 | 15 110 / 15 990 / 16 300 | 20 910 / 27 091 / 29 061 | 28 540 / 55 900 / 81 810 | 1 449 341 / 1 871 953 / 2 439 158 |
| 16 | 2 | 3 | 39 985 / 46 438 / 47 351 | 39 732 / 46 439 / 47 352 | 0 / 0 / 254 | 15 250 / 15 350 / 15 861 | 21 330 / 21 920 / 36 220 | 29 910 / 31 380 / 54 650 | 1 450 180 / 1 470 110 / 2 841 101 |
| 64 | 1 | 3 | 47 405 / 47 487 / 47 751 | 47 406 / 47 488 / 47 752 | 0 / 0 / 0 | 15 070 / 15 150 / 15 270 | 21 631 / 21 710 / 22 290 | 28 660 / 29 121 / 29 200 | 1 104 098 / 1 140 228 / 1 299 109 |
| 64 | 2 | 3 | 42 333 / 45 952 / 47 720 | 42 334 / 45 953 / 47 721 | 0 / 0 / 0 | 15 070 / 15 371 / 16 360 | 21 530 / 23 350 / 24 890 | 28 380 / 30 680 / 38 930 | 878 166 / 988 167 / 1 768 633 |
| 256 | 1 | 3 | 45 756 / 47 841 / 48 218 | 45 757 / 47 842 / 48 219 | 0 / 0 / 0 | 14 710 / 15 050 / 15 530 | 20 520 / 21 640 / 22 400 | 28 471 / 28 920 / 31 470 | 1 261 379 / 1 504 401 / 2 878 271 |
| 256 | 2 | 3 | 44 497 / 46 220 / 46 261 | 44 498 / 46 221 / 46 265 | 0 / 0 / 0 | 15 280 / 15 400 / 15 770 | 21 900 / 22 450 / 23 370 | 30 560 / 30 610 / 32 060 | 1 312 959 / 1 720 773 / 1 789 272 |
| 1024 | 1 | 3 | 45 079 / 46 209 / 46 281 | 45 080 / 46 210 / 46 282 | 0 / 0 / 0 | 15 220 / 15 390 / 15 600 | 21 230 / 21 350 / 22 700 | 28 681 / 28 690 / 30 870 | 1 208 559 / 1 441 490 / 1 969 284 |
| 1024 | 2 | 3 | 39 384 / 45 169 / 46 386 | 39 385 / 45 170 / 46 387 | 0 / 0 / 0 | 15 341 / 15 540 / 16 400 | 22 730 / 22 870 / 31 140 | 29 830 / 31 080 / 63 141 | 1 208 858 / 1 243 379 / 1 905 054 |
| 4096 | 1 | 3 | 45 247 / 46 352 / 46 511 | 45 248 / 46 365 / 46 552 | 0 / 0 / 0 | 15 290 / 15 360 / 15 430 | 21 071 / 23 100 / 23 111 | 28 360 / 30 200 / 31 691 | 1 189 758 / 1 406 771 / 1 435 140 |
| 4096 | 2 | 3 | 39 359 / 41 432 / 45 015 | 39 360 / 41 433 / 45 016 | 0 / 0 / 0 | 15 760 / 16 351 / 16 780 | 23 020 / 25 330 / 38 280 | 31 651 / 51 771 / 93 151 | 1 172 269 / 1 287 269 / 8 686 552 |
| 65536 | 1 | 3 | 39 393 / 41 268 / 46 287 | 39 394 / 41 269 / 46 288 | 0 / 0 / 0 | 15 360 / 16 710 / 16 730 | 23 581 / 24 640 / 36 750 | 31 310 / 39 381 / 71 440 | 1 208 838 / 2 816 670 / 3 117 562 |
| 65536 | 2 | 3 | 37 515 / 41 703 / 47 954 | 37 516 / 41 704 / 47 972 | 0 / 0 / 0 | 14 680 / 16 700 / 16 800 | 23 170 / 24 860 / 40 460 | 30 170 / 36 400 / 69 000 | 2 846 390 / 2 891 130 / 2 914 221 |

### 4.3 M2, enregistreur (`m2_enregistreur_debit_et_taille`)

Bus à `delai_frein` de 10 s, capture par `enregistrer_bus` (strict : abonnement de capacité 1 024 ; télémétrie : 65 536), émission en boucle fermée. `ecrites_par_s` = `commitees / (t2 − t0)`. Les 38 points ont `observees = commitees + perdues`, session `close`, aucun `-wal` ni `-shm` après la clôture, aucune émission refusée. Le débit dépend du disque, du système de fichiers et de `synchronous = FULL` ; la durée de clôture est celle d'une fin par `Ferme`, pas celle d'un arrêt sur signal (JRN-24).

| niveau | n | octets_utiles | passe | n rép. | ecrites_par_s | emission_ns | cloture_ns | taille_db_octets | octets_par_trame | commitees | perdues | trous |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| strict | 10000 | 8 | 1 | 3 | 10 005 / 12 360 / 14 512 | 542 011 453 / 601 951 536 / 765 850 569 | 147 046 402 / 207 087 156 / 233 561 237 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 10000 | 8 | 2 | 3 | 14 015 / 14 955 / 15 157 | 506 264 851 / 508 051 954 / 558 211 381 | 151 673 291 / 155 303 788 / 162 370 578 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 8 | 1 | 3 | 15 658 / 17 023 / 18 540 | 5 240 348 980 / 5 648 635 907 / 6 237 067 450 | 149 110 896 / 153 342 046 / 225 726 459 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 8 | 2 | 3 | 15 508 / 17 813 / 18 599 | 5 220 753 810 / 5 462 414 682 / 6 194 889 750 | 151 320 778 / 155 713 190 / 253 038 974 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 0 | 1 | 3 | 15 676 / 18 469 / 18 485 | 5 246 605 914 / 5 252 024 223 / 6 221 646 345 | 157 253 034 / 162 161 849 / 163 009 615 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 0 | 2 | 3 | 16 734 / 17 683 / 18 845 | 5 157 277 142 / 5 508 623 251 / 5 800 519 797 | 146 505 704 / 148 945 382 / 175 077 828 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 1000000 | 8 | 1 | 1 | 16 571 | 60 176 633 905 | 167 870 017 | 58 961 920 | 58 | 1 000 000 | 0 | 0 |
| strict | 1000000 | 8 | 2 | 1 | 17 289 | 57 551 722 912 | 287 563 126 | 58 961 920 | 58 | 1 000 000 | 0 | 0 |
| telemetrie | 10000 | 8 | 1 | 3 | 7 641 / 11 125 / 12 759 | 240 441 169 / 241 532 806 / 263 896 777 | 519 829 427 / 658 416 274 / 1 067 077 112 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 10000 | 8 | 2 | 3 | 13 782 / 13 865 / 13 919 | 223 694 782 / 237 064 277 / 250 197 841 | 475 340 833 / 484 146 536 / 494 698 241 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 8 | 1 | 3 | 15 852 / 17 086 / 17 672 | 2 286 350 302 / 2 293 742 561 / 2 549 836 110 | 3 302 619 309 / 3 364 788 425 / 4 021 917 062 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 8 | 2 | 3 | 11 850 / 17 887 / 18 122 | 2 318 267 404 / 2 576 483 833 / 2 796 946 664 | 2 793 472 779 / 3 199 766 845 / 3 989 084 264 | 4 530 176 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 77 805 / 100 000 / 100 000 | 0 / 0 / 22 195 | 0 / 0 / 20 |
| telemetrie | 100000 | 0 | 1 | 3 | 15 563 / 18 388 / 19 320 | 2 135 272 119 / 2 209 475 529 / 2 289 467 749 | 3 040 552 760 / 3 148 583 587 / 4 215 893 727 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 0 | 2 | 3 | 16 343 / 16 367 / 17 350 | 2 259 210 682 / 2 277 536 129 / 2 291 817 523 | 3 471 842 024 / 3 841 141 828 / 3 850 457 481 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |

### 4.4 M3, lien en mémoire (`m3_lien_memoire`)

Aller simple (100 000 messages, latence par message) :

| forme | taille_octets | capacite | passe | n rép. | messages_par_s | octets_par_s | lat_p50_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| aller_simple | 8 | 1 | 1 | 3 | 428 939 / 430 236 / 432 408 | 3 431 513 / 3 441 892 / 3 459 267 | 2 490 / 2 530 / 2 580 | 7 820 / 8 070 / 8 310 | 63 311 / 66 071 / 92 771 |
| aller_simple | 8 | 1 | 2 | 3 | 408 087 / 410 170 / 412 340 | 3 264 701 / 3 281 361 / 3 298 722 | 2 510 / 2 570 / 2 650 | 8 671 / 8 721 / 9 400 | 35 690 / 143 161 / 144 191 |
| aller_simple | 8 | 16 | 1 | 3 | 1 389 234 / 1 403 308 / 1 406 385 | 11 113 877 / 11 226 467 / 11 251 083 | 5 530 / 5 630 / 6 470 | 14 330 / 14 770 / 14 970 | 49 500 / 95 091 / 129 961 |
| aller_simple | 8 | 16 | 2 | 3 | 1 349 752 / 1 350 057 / 1 356 208 | 10 798 019 / 10 800 457 / 10 849 665 | 5 500 / 5 500 / 5 820 | 14 180 / 14 850 / 15 541 | 41 641 / 48 120 / 72 841 |
| aller_simple | 64 | 1 | 1 | 3 | 404 219 / 431 922 / 432 384 | 25 870 029 / 27 643 044 / 27 672 605 | 2 481 / 2 540 / 2 660 | 7 790 / 7 800 / 9 230 | 63 070 / 133 751 / 151 101 |
| aller_simple | 64 | 1 | 2 | 3 | 402 284 / 406 144 / 407 798 | 25 746 224 / 25 993 229 / 26 099 119 | 2 560 / 2 590 / 2 600 | 8 420 / 8 720 / 8 880 | 65 630 / 175 382 / 196 992 |
| aller_simple | 64 | 16 | 1 | 3 | 1 384 778 / 1 393 541 / 1 441 272 | 88 625 820 / 89 186 667 / 92 241 458 | 5 470 / 5 740 / 5 970 | 13 480 / 14 600 / 14 820 | 39 510 / 44 771 / 77 440 |
| aller_simple | 64 | 16 | 2 | 3 | 1 414 795 / 1 415 724 / 1 431 591 | 90 546 887 / 90 606 379 / 91 621 858 | 5 400 / 5 400 / 5 500 | 13 340 / 13 660 / 15 060 | 38 630 / 43 520 / 55 630 |
| aller_simple | 448 | 1 | 1 | 3 | 425 044 / 433 998 / 441 133 | 190 420 133 / 194 431 133 / 197 627 789 | 2 340 / 2 420 / 2 530 | 7 830 / 8 120 / 8 630 | 63 291 / 118 161 / 1 098 048 |
| aller_simple | 448 | 1 | 2 | 3 | 401 262 / 403 234 / 406 743 | 179 765 692 / 180 649 252 / 182 221 029 | 2 540 / 2 540 / 2 540 | 8 900 / 9 150 / 9 540 | 45 890 / 48 910 / 234 071 |
| aller_simple | 448 | 16 | 1 | 3 | 1 105 593 / 1 162 067 / 1 213 380 | 495 305 986 / 520 606 016 / 543 594 514 | 6 590 / 7 100 / 7 230 | 17 210 / 17 710 / 19 180 | 155 861 / 330 612 / 1 270 239 |
| aller_simple | 448 | 16 | 2 | 3 | 1 299 485 / 1 333 315 / 1 345 226 | 582 169 388 / 597 325 504 / 602 661 268 | 5 760 / 6 180 / 6 450 | 14 640 / 14 900 / 15 901 | 41 290 / 54 190 / 107 791 |

Aller-retour (10 000 échanges, durée de chaque échange) :

| forme | taille_octets | capacite | passe | n rép. | echanges_par_s | echange_p50_ns | echange_p95_ns | echange_p99_ns | echange_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| aller_retour | 8 | 1 | 1 | 3 | 51 949 / 54 094 / 54 103 | 17 330 / 17 380 / 17 521 | 23 091 / 23 761 / 24 911 | 34 590 / 36 920 / 37 810 | 465 043 / 590 014 / 2 868 541 |
| aller_retour | 8 | 1 | 2 | 3 | 49 872 / 51 117 / 53 183 | 17 240 / 17 481 / 17 690 | 23 730 / 24 380 / 26 210 | 35 650 / 35 931 / 38 200 | 840 786 / 1 420 210 / 2 625 939 |
| aller_retour | 8 | 16 | 1 | 3 | 49 908 / 52 014 / 52 322 | 17 360 / 17 430 / 18 221 | 24 570 / 26 210 / 27 300 | 35 870 / 38 381 / 38 990 | 684 145 / 2 196 856 / 2 287 607 |
| aller_retour | 8 | 16 | 2 | 3 | 51 454 / 51 967 / 53 246 | 17 100 / 17 450 / 17 550 | 22 750 / 23 540 / 23 840 | 34 770 / 36 240 / 36 360 | 776 426 / 890 256 / 949 617 |
| aller_retour | 64 | 1 | 1 | 3 | 29 340 / 47 360 / 52 709 | 17 391 / 18 690 / 30 700 | 25 090 / 26 240 / 44 570 | 39 550 / 42 500 / 84 690 | 663 295 / 1 867 594 / 2 047 805 |
| aller_retour | 64 | 1 | 2 | 3 | 31 132 / 37 801 / 40 921 | 19 800 / 20 001 / 22 021 | 32 440 / 41 110 / 46 250 | 60 310 / 110 401 / 159 481 | 1 542 771 / 1 852 863 / 2 953 921 |
| aller_retour | 64 | 16 | 1 | 3 | 52 063 / 52 943 / 54 657 | 17 010 / 17 170 / 17 450 | 22 640 / 23 150 / 26 100 | 32 310 / 36 640 / 39 380 | 869 446 / 884 496 / 1 154 108 |
| aller_retour | 64 | 16 | 2 | 3 | 47 234 / 50 674 / 50 695 | 17 690 / 17 750 / 18 010 | 23 790 / 24 230 / 24 920 | 37 820 / 38 370 / 46 870 | 1 233 879 / 1 327 849 / 2 197 426 |
| aller_retour | 448 | 1 | 1 | 3 | 50 341 / 51 511 / 51 969 | 17 390 / 17 410 / 17 780 | 23 900 / 25 020 / 25 120 | 39 951 / 40 741 / 40 831 | 789 716 / 938 706 / 1 066 617 |
| aller_retour | 448 | 1 | 2 | 3 | 50 621 / 51 789 / 52 528 | 17 550 / 17 710 / 17 820 | 22 880 / 23 620 / 25 491 | 32 930 / 35 720 / 36 250 | 771 795 / 808 096 / 842 416 |
| aller_retour | 448 | 16 | 1 | 3 | 49 201 / 50 826 / 51 629 | 17 611 / 17 900 / 18 060 | 23 690 / 24 860 / 25 010 | 35 720 / 40 011 / 44 201 | 896 456 / 2 144 165 / 2 869 050 |
| aller_retour | 448 | 16 | 2 | 3 | 50 549 / 51 814 / 53 130 | 17 330 / 17 370 / 17 630 | 22 440 / 23 260 / 28 290 | 34 031 / 35 381 / 39 041 | 1 058 527 / 1 217 249 / 1 271 779 |

### 4.5 M3, chaîne Pico (`m3_chaine_pico`)

Demandeur de mesure, deux liaisons sur un bus, répondeur, sous `pico_requete::MANIFESTE` ; 1 000 échanges par requête (200 pour l'écho de 447 octets). Trames émises sur le bus par échange : 2 (écho de 0 et de 6 octets), 3 (`Compter`, d'après 3 000 trames pour 1 000 échanges), 128 (écho de 447 octets : 64 par sens). Aucun échec d'échange, aucune réponse fausse, chaque module lancé une seule fois, aucun refus de budget ni de droit, aucun accès indisponible (96 lignes `m3_chaine_pico_module` de la sortie brute).

| requete | passe | n rép. | echanges_reussis | echanges_par_s | echange_p50_ns | echange_p95_ns | echange_p99_ns | echange_max_ns | bus_emises |
|---|---|---|---|---|---|---|---|---|---|
| echo_0 | 1 | 3 | 1 000 / 1 000 / 1 000 | 30 553 / 38 146 / 41 074 | 22 980 / 23 810 / 33 930 | 32 380 / 34 980 / 45 161 | 47 720 / 48 940 / 58 070 | 64 590 / 97 770 / 188 912 | 2 000 / 2 000 / 2 000 |
| echo_0 | 2 | 3 | 1 000 / 1 000 / 1 000 | 28 849 / 34 480 / 37 150 | 25 640 / 26 830 / 34 950 | 36 581 / 43 030 / 45 740 | 50 941 / 56 251 / 58 351 | 63 181 / 74 851 / 78 840 | 2 000 / 2 000 / 2 000 |
| echo_6 | 1 | 3 | 1 000 / 1 000 / 1 000 | 31 734 / 32 498 / 44 164 | 20 980 / 26 670 / 27 690 | 29 050 / 45 620 / 46 951 | 37 600 / 60 410 / 64 561 | 62 000 / 100 471 / 241 142 | 2 000 / 2 000 / 2 000 |
| echo_6 | 2 | 3 | 1 000 / 1 000 / 1 000 | 33 061 / 38 807 / 39 387 | 23 330 / 24 730 / 30 210 | 30 501 / 32 020 / 37 991 | 39 820 / 46 371 / 46 720 | 50 090 / 56 760 / 104 211 | 2 000 / 2 000 / 2 000 |
| echo_447 | 1 | 3 | 200 / 200 / 200 | 976 / 993 / 1 003 | 1 003 507 / 1 010 317 / 1 015 827 | 1 130 589 / 1 145 279 / 1 269 249 | 1 192 258 / 1 201 068 / 1 408 090 | 1 227 619 / 1 425 630 / 1 482 601 | 25 600 / 25 600 / 25 600 |
| echo_447 | 2 | 3 | 200 / 200 / 200 | 895 / 951 / 1 016 | 977 847 / 1 014 597 / 1 079 307 | 1 175 509 / 1 306 959 / 1 331 199 | 1 297 009 / 1 352 720 / 1 370 300 | 1 367 979 / 1 374 420 / 1 408 010 | 25 600 / 25 600 / 25 600 |
| compter | 1 | 3 | 1 000 / 1 000 / 1 000 | 28 158 / 31 308 / 32 258 | 30 640 / 32 001 / 33 960 | 41 770 / 47 291 / 50 710 | 50 320 / 55 220 / 61 670 | 75 741 / 103 321 / 183 561 | 3 000 / 3 000 / 3 000 |
| compter | 2 | 3 | 1 000 / 1 000 / 1 000 | 26 607 / 30 084 / 31 366 | 31 101 / 32 880 / 36 640 | 44 540 / 44 921 / 51 760 | 51 790 / 57 871 / 64 631 | 77 561 / 78 441 / 87 580 | 3 000 / 3 000 / 3 000 |

### 4.6 M4, sessions du journal (`m4_derniere_session_selon_le_nombre_de_sessions`)

Une session = `ouvrir_session` puis `clore_session` (deux validations). Durées de `derniere_session` et de `sessions` : médiane et maximum sur 100 appels. Le palier de 10 000 sessions n'a pas été atteint : la création a dépassé `LIMITE_MESURE` (120 s) à 4 059 sessions (passe 1) et 4 181 (passe 2), lignes `etat=non_terminee`. `taille_db_octets` est la taille du seul fichier `.db`, lue base ouverte : le `-wal` n'est pas additionné (présent, voir la sortie brute), donc la colonne ne mesure pas l'espace occupé tant que la base n'est pas close. La première campagne, base ouverte, sous-estime fortement la taille : l'outil imprime désormais `taille_wal_octets` et une ligne M4 `base_close=true` qui donne la taille du `.db` après fermeture. Exemple à 100 sessions : 4 096 octets base ouverte contre 20 480 base close, avec un `-wal` de 844 632 octets. Ces chiffres seront refaits à la campagne au calme.

| sessions | passe | n rép. | creation_cumulee_ns | derniere_session_p50_ns | derniere_session_max_ns | sessions_p50_ns | sessions_max_ns | taille_db_octets |
|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 1 | 25 285 441 | 28 150 | 146 411 | 27 950 | 38 350 | 4 096 |
| 1 | 2 | 1 | 25 585 622 | 22 040 | 159 512 | 21 950 | 41 871 | 4 096 |
| 10 | 1 | 1 | 293 155 073 | 52 811 | 144 592 | 52 620 | 88 101 | 4 096 |
| 10 | 2 | 1 | 248 510 227 | 42 691 | 109 700 | 42 400 | 65 191 | 4 096 |
| 100 | 1 | 1 | 2 662 576 449 | 159 732 | 222 752 | 155 761 | 168 721 | 4 096 |
| 100 | 2 | 1 | 2 569 464 400 | 154 921 | 291 752 | 154 731 | 234 062 | 4 096 |
| 1000 | 1 | 1 | 28 361 604 440 | 1 292 119 | 1 963 564 | 1 239 509 | 1 603 021 | 61 440 |
| 1000 | 2 | 1 | 27 765 099 392 | 1 268 779 | 2 290 126 | 1 224 629 | 2 207 655 | 61 440 |

### 4.7 M5, registre (`m5_registre_duree_selon_la_profondeur`)

`verifier` sur une chaîne de `N` modules (chacun dépend du précédent) ; ordre « chaine » = inscrits du premier au dernier, « inverse » = du dernier au premier ; médiane et maximum sur 5 appels ; le résultat est `ok` partout.

| modules | ordre | passe | n rép. | verifier_p50_ns | verifier_max_ns |
|---|---|---|---|---|---|
| 10 | chaine | 1 | 1 | 12 961 | 30 390 |
| 10 | chaine | 2 | 1 | 9 030 | 25 411 |
| 10 | inverse | 1 | 1 | 12 780 | 14 870 |
| 10 | inverse | 2 | 1 | 10 300 | 35 941 |
| 100 | chaine | 1 | 1 | 511 753 | 610 274 |
| 100 | chaine | 2 | 1 | 323 652 | 341 453 |
| 100 | inverse | 1 | 1 | 538 434 | 560 814 |
| 100 | inverse | 2 | 1 | 398 913 | 431 733 |
| 1000 | chaine | 1 | 1 | 29 184 309 | 35 183 031 |
| 1000 | chaine | 2 | 1 | 24 230 192 | 27 454 455 |
| 1000 | inverse | 1 | 1 | 32 017 619 | 34 124 954 |
| 1000 | inverse | 2 | 1 | 25 451 231 | 28 362 492 |

### 4.8 M5b (`m5_registre_profondeur_limite`, destructif, lancé seul)

> **Note du 22/12/2026 : caduc depuis D-11b, voir le rapport du 22/12** ([`2026-12-22-reception-arret-registre.md`](2026-12-22-reception-arret-registre.md) §3.3). Le parcours du registre est itératif depuis la fusion `a29c9f2` : la pile ne déborde plus, l'essai n'est plus destructif. Le texte ci-dessous est gardé tel quel.

Fil de 2 Mio de pile, ordre inverse, `N` doublé depuis 1 000. Extrait de la sortie brute (lignes `tentee` de 1 000 à 8 000 omises), dernières lignes de la commande :

```
MESURE;m5_profondeur;reussie=1000;duree_ns=24778556;resultat_ok=true
MESURE;m5_profondeur;reussie=2000;duree_ns=73573522;resultat_ok=true
MESURE;m5_profondeur;reussie=4000;duree_ns=326455537;resultat_ok=true
MESURE;m5_profondeur;reussie=8000;duree_ns=1615832777;resultat_ok=true
MESURE;m5_profondeur;tentee=16000
thread '<unknown>' has overflowed its stack
fatal runtime error: stack overflow, aborting
(signal: 6, SIGABRT: process abort signal)
```

La dernière ligne `tentee` sans `reussie` est 16 000 : la pile de 2 Mio déborde entre 8 000 et 16 000 inscriptions en ordre inverse. Le processus d'essai est mort par `SIGABRT` (signal 6) ; `cargo` a rendu le code 101. La limite de 30 s par appel n'a pas été atteinte. Le fil principal d'`app` a une autre pile (8 Mio par défaut sous Linux) : non mesurée.

## 5. Lecture

- **Émission (première courbe).** Le débit obtenu suit l'offert jusqu'à 32 000 par seconde (écart de l'ordre de 0,2 %). À 64 000 offertes il tombe à 45 603 (passe 1) et 41 995 (passe 2) en médiane, et la boucle fermée de M1 capacité plafonne au même ordre de grandeur (de 37 000 à 48 000 par seconde). Aucune perte n'est comptée sur la courbe : toutes les trames émises sont livrées. Le décrochage est celui de l'émission seule, sans que l'outil distingue l'émetteur du bus (aucun crochet, A17).
- **Latence d'émission.** p50 de 29 µs au premier palier à 16 µs au palier de 64 000 ; p99 en médiane de 156 µs au plus à 2 000 offertes jusqu'à 30 µs au palier de 64 000 ; maximum de 0,4 à 2,3 ms sans tendance lisible. La latence médiane baisse quand le débit monte ; cet effet n'est pas expliqué ici.
- **Réception.** Le débit obtenu suit l'offert jusqu'à 256 000 par seconde ; à 512 000 offertes il vaut de 371 644 à 407 360, avec de 104 011 à 140 158 trames saturées dans la file du réseau. L'abonné ne perd rien dans cette montée (`perdues` à 0) : ce qui sature en premier est la file de nœud du bus, pas l'abonné. La latence de réception est de l'ordre de 1,09 ms dès le premier palier, contre quelques dizaines de microsecondes en émission. Cause : `NoeudVirtuel::recv` (`crates/runtime/src/virtuel.rs:388-393`) attend toujours `tokio::time::sleep_until(remise.echeance)`, même quand la latence est nulle ; la roue de minuterie de tokio arrondit à la milliseconde supérieure et l'outil émet sur un `interval` d'1 ms, donc chaque trame attend le tic suivant. Preuve, par une expérience faite hors dépôt et sans la minuterie : p50 à 1 000/s de 1 090 µs avec minuterie contre 28 à 32 µs sans ; trames saturées à 512 000/s de 104 000 à 140 000 contre 19 600 à 23 500 ; débit obtenu à 512 000/s de 372 000 à 407 000 contre 488 000 à 492 000 ; dernier palier atteint 512 000 contre 1 024 000. Le décrochage en réception dépend donc de `CAPACITE_RESEAU` = 1 024 et de la minuterie, pas de la vitesse du bus.
- **Capacité de file.** Seule la capacité de 16 compte des pertes (maximum 82 en passe 1 et 254 en passe 2) ; de 64 à 65 536, aucune perte en boucle fermée. Le débit obtenu ne varie pas de façon lisible avec la capacité, à ce bruit.
- **Enregistreur.** Le débit d'écriture est de 7 641 à 19 320 trames par seconde pour toutes les formes mesurées ; en strict, c'est l'enregistreur qui freine l'émission (l'émission de 100 000 trames dure de 5,2 à 6,2 s, contre 2,1 à 2,8 s en télémétrie), alors que la clôture est brève (de 0,15 à 0,29 s). En télémétrie, l'émission finit plus tôt mais la clôture dure de 2,8 à 4,2 s à 100 000 trames : la file de 65 536 se vide après l'émission. Une répétition de la passe 2 (télémétrie, 100 000 trames de 8 octets) a perdu 22 195 trames, écrites dans 20 trous ; aucune autre. Taille par trame : 50 octets pour 0 octet utile, de 57 à 58 pour 8 octets, stable d'un point à l'autre. Les 1 000 000 de trames en strict ont duré de 57,6 à 60,2 s d'émission.
- **Lien.** En aller simple, la capacité 16 donne environ trois fois le débit de la capacité 1, et la taille du message baisse peu le nombre de messages par seconde. En aller-retour, l'échange dure de 17 à 20 µs en médiane quelle que soit la taille ou la capacité ; la dispersion du maximum est large (de 0,5 à 3 ms).
- **Chaîne Pico.** Un échange de 0, de 6 octets ou `Compter` coûte de 21 à 37 µs en médiane selon les répétitions, soit de 26 600 à 44 200 échanges par seconde ; l'écho de 447 octets (64 trames par sens) coûte environ 1 ms et donne près de 1 000 échanges par seconde. Déduction, non mesurée : 128 trames à environ 8 µs chacune suffisent à faire 1 ms. Les liaisons Pico sont sur la même `Fabric`, sans `recv`.
- **Ce qui varie beaucoup d'une répétition à l'autre.** Les maxima de latence (facteur 2 à 10), le débit de l'écho de 64 octets en aller-retour de capacité 1 (de 29 340 à 52 709 échanges par seconde en passe 1), les durées de clôture en télémétrie, et le palier de 64 000 en émission (de 38 387 à 47 276).
- **M4.** La durée de `derniere_session` croît avec le nombre de sessions, à peu près proportionnellement : de 28 µs (1 session) à 1,27 ms (1 000 sessions) en médiane. La création d'une session (deux validations, `synchronous = FULL`) prend de 25 à 29 ms.
- **M5.** `verifier` croît plus vite que le nombre de modules : de 9 à 13 µs pour 10, de 0,32 à 0,54 ms pour 100, de 24 à 32 ms pour 1 000. Les deux ordres d'inscription donnent le même ordre de grandeur.

## 6. Limites de la méthode

- Pas d'outil statistique : minimum, médiane, maximum sur 3 répétitions (une seule pour 1 000 000 de trames, M4, M5a et M5b) ; pas d'intervalle de confiance.
- Latence comptée depuis l'envoi réel de la trame, donc sous-estimée au-delà du décrochage : quand l'émission prend du retard sur le débit offert, le retard n'est pas dans la latence.
- Pas de temps d'un tic de tokio sous la milliseconde : l'offert est tenu par rafales d'un tic de 1 ms.
- Un seul abonné, un seul bus, un seul émetteur ; pas de filtre ; trames de 8 octets.
- Machine non isolée : voir l'en-tête et le §1.
- L'enregistreur est arrêté par `Ferme`, pas par signal (JRN-24) ; les durées de clôture ne disent rien d'un arrêt sur signal.
- Bus sans arbitrage ni débit binaire : « débit » est un nombre de trames par seconde du logiciel, pas une charge de bus.
- `VmHWM` est une crête du processus entier, lue de façon approchée (voir §1) ; aucune mesure du processeur.
- M1 réception n'est pas exploitable pour un profil en l'état ; constat produit sur `virtuel.rs` ouvert pour D-09b (cause au §5).
- M1 réception : `obtenu_par_s` compte des trames tirées pendant le drain, après la fenêtre d'émission. Le biais est d'au plus 1 024 trames par seconde, soit environ 0,25 % au décrochage.
- M2 : `ecrites_par_s` inclut l'ouverture de la base et de la session, soit environ 25 à 29 ms d'après M4. Ce coût pèse à N = 10 000 (12 000 à 15 000 trames/s) plus qu'à N = 100 000 (17 000 à 18 000).
- M4 : `taille_db_octets` de la première campagne ne compte que le `.db`, base ouverte, et sous-estime fortement la taille (voir §4.6). Le palier de 10 000 sessions reste hors d'atteinte : à 25 à 29 ms par session, il faut environ 280 s, au-delà de la limite de 120 s ; c'est un résultat, pas un défaut de l'outil.
- M5b : la chaîne fabriquée par `Box::leak` est de dépendance simple ; l'ordre inverse est celui qui descend en profondeur (d'après la lecture de `visiter`, un parcours en ordre direct reste à une profondeur de 1 ; non mesuré) ; le temps de `verifier` croît plus vite que `N`, ce qui fixerait de toute façon la durée du doublement.

## 7. Constats repris

- **D07A1-04** (`derniere_session` charge toutes les sessions du flux). Mesuré en M4 : la durée de `derniere_session` et celle de `sessions` sont proches l'une de l'autre à chaque taille, et croissent avec le nombre de sessions (§4.6). `derniere_session` est appelée à l'ouverture d'une capture, une fois (`reprendre`, dans le fichier du jour) ; un fichier du jour reçoit une session par lancement de capture. Mesuré, non décidé : décision en D-09b.
- **D02-05** (parcours récursif du registre). Mesuré en M5a (durée de `verifier` selon `N`, §4.7) et M5b (une pile de 2 Mio déborde entre 8 000 et 16 000 inscriptions en ordre inverse, mort du processus par `SIGABRT`, §4.8). Mesuré, non décidé : décision en D-09b.

## 8. Ce qui reste à mesurer

- Familles laissées (A19) : isolation multi-bus (2), éventail d'abonnés (3), échelle du runtime (6), isolation des pannes (7), montée en capacité (8), endurance (9) ; coût de copie de `CanFrame` (Q-18).
- Non obtenu faute de crochet (A17) : savoir si le décrochage en émission vient de l'émetteur ou de la tâche du bus.
- Non obtenu faute de temps ou d'outil : M4 à 10 000 sessions (création trop lente pour `LIMITE_MESURE`) ; la pile du fil principal d'`app` (8 Mio) ; la taille de la base avec son `-wal` ; la profondeur de débordement précise entre 8 000 et 16 000 ; une mesure statistique de la dispersion (A1).
- Plafonds de durée (Q-40, Q-46), bornes de `open` et `close` (Q-36) : non mesurés ici.

## 9. Matière pour D-09b

| Sujet à proposer en D-09b | Mesure |
|---|---|
| Profils léger, nominal, lourd, stress (Q-06) ; latences (Q-07) | M1 (§3, §4.1) |
| Capacité des files d'abonnés ; plafond de 65 536 (Q-37) | M1 capacité (§4.2) |
| Capacité de file et débit du journal, délai d'arrêt (JRN-08, JRN-24), quota (Q-41, Q-09) | M2 (§4.3) |
| Limites de sessions et de travail en cours ; échéances des packs | M3 (§4.4, §4.5) |
| `derniere_session` (D07A1-04) | M4 (§4.6) |
| Parcours du registre (D02-05) | M5 (§4.7, §4.8) |
| Plafonds de durée (Q-40, Q-46), bornes de `open` et `close` (Q-36) | non mesuré ici |
