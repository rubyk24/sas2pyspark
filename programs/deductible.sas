/* Shares every bill between the member and the insurer. The member pays the first 1500 of a year.
   Watch out: what is left of the deductible depends on what was paid on all rows before. */
/* input bills: member_id $4, service_date date9., allowed 8 */

data bills_by_year;
  set bills;
  year = year(service_date);
run;

proc sort data=bills_by_year;
  by member_id year service_date;
run;

data shared;
  set bills_by_year;
  by member_id year;
  retain used;
  if first.year then used = 0;
  open = 1500 - used;
  member_pays = min(allowed, open);
  if member_pays < 0 then member_pays = 0;
  used = used + member_pays;
  insurer_pays = round((allowed - member_pays) * 0.8, 0.01);
  if used >= 1500 then done = 'Y';
  else done = 'N';
run;
