-- 2026-12-17_categories_libres.sql
-- L'ancien script n'écrivait que des catégories « U19F », « U18F »… (contrainte de vérification) ;
-- la plateforme utilise « U19 », « U23 », « U16 »… (et « U » si inconnue). Contraintes retirées.
alter table matchs        drop constraint if exists matchs_categorie_check;
alter table entrainements drop constraint if exists entrainements_categorie_check;
alter table joueuses      drop constraint if exists joueuses_categorie_check;
