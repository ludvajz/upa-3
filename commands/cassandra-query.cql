SELECT dat_uhr, ac_ag, nazev_esu, c_dok, zkr_typ
FROM upa.invoices_by_supplier_month
WHERE export_year = ? AND ico_esu = ? AND pay_month = ?
  AND dat_uhr >= ? AND dat_uhr < ?
ORDER BY dat_uhr DESC, ac_ag ASC;
