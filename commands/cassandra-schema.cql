CREATE KEYSPACE IF NOT EXISTS upa
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};

CREATE TABLE IF NOT EXISTS upa.invoice_by_id (
    export_year smallint,
    ac_ag text,
    ktg_naz_upr text,
    nazev_esu text,
    ico_esu text,
    ac_esu text,
    zkr_typ text,
    vs text,
    c_mena decimal,
    mena_zkr text,
    c_dok decimal,
    dat_uup date,
    dat_vyst date,
    dat_spl date,
    dat_uhr date,
    popis text,
    pol text,
    nazev_kry text,
    c_kry decimal,
    ac_sml text,
    PRIMARY KEY ((export_year, ac_ag))
);

CREATE TABLE IF NOT EXISTS upa.invoices_by_supplier_month (
    export_year smallint,
    ico_esu text,
    pay_month tinyint,
    dat_uhr date,
    ac_ag text,
    nazev_esu text,
    c_dok decimal,
    zkr_typ text,
    PRIMARY KEY ((export_year, ico_esu, pay_month), dat_uhr, ac_ag)
) WITH CLUSTERING ORDER BY (dat_uhr DESC, ac_ag ASC);
