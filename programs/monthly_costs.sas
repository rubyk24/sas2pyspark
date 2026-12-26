/* Twelve monthly columns: fills the empty ones, adds them up and finds the dearest month. */
/* input costs: member_id $4 key, m1 8, m2 8, m3 8, m4 8, m5 8, m6 8 */

data monthly_costs;
  set costs;
  array m{6} m1-m6;
  array share{6} share1-share6;
  empty = nmiss(of m1-m6);
  total = sum(of m{*});
  highest = 0;
  best_month = .;
  do i = 1 to dim(m);
    if m{i} = . then m{i} = 0;
    if m{i} > highest then do;
      highest = m{i};
      best_month = i;
    end;
  end;
  do i = 1 to 6;
    if total > 0 then share{i} = round(m{i} / total, 0.001);
  end;
  drop i;
run;
