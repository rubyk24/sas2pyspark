/* Two ways to add up that look the same.
   Watch out: `total + paid` skips missing amounts, `strict = strict + paid` never recovers from one. */
/* input claims: member_id $4, service_date date9., paid 8 */

proc sort data=claims;
  by member_id service_date;
run;

data running_totals;
  set claims;
  by member_id;
  retain strict highest;
  if first.member_id then do;
    total = 0;
    strict = 0;
    highest = .;
  end;
  total + paid;
  strict = strict + paid;
  highest = max(highest, paid);
  if paid > 500 then large + 1;
  days_since = service_date - lag(service_date);
  if first.member_id then days_since = .;
  format service_date date9.;
run;
