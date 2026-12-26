/* Joins overlapping and touching periods of cover into one.
   Watch out: a short period can lie inside a longer one before it, so the end that counts is the
   latest end so far and not the end of the row before. No window function can express this alone. */
/* input cover: member_id $4, start_date date9., end_date date9. */

proc sort data=cover;
  where start_date ne . and start_date <= end_date;
  by member_id start_date end_date;
run;

data coverage_periods;
  set cover;
  by member_id;
  retain from_date to_date;
  if first.member_id then do;
    from_date = start_date;
    to_date = end_date;
  end;
  else if start_date <= to_date + 1 then to_date = max(to_date, end_date);
  else do;
    output;
    from_date = start_date;
    to_date = end_date;
  end;
  if last.member_id then output;
  keep member_id from_date to_date;
  format from_date to_date date9.;
run;
