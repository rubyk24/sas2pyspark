/* Ages, waiting times and period ends.
   Watch out: INTCK('year') counts New Years, not birthdays. */
/* input visits: visit_id $4 key, birth_date date9., booked date9., seen date9. */

data dates;
  set visits;
  waited = seen - booked;
  weeks = intck('week', booked, seen);
  years = intck('year', birth_date, seen);
  age = int((seen - birth_date) / 365.25);
  month_end = intnx('month', seen, 0, 'e');
  next_quarter = intnx('qtr', seen, 1);
  same_day = intnx('month', seen, 1, 's');
  weekend = weekday(seen) in (1, 7);
  label_text = put(seen, yymmdd10.) || '/' || put(seen, date9.);
  if seen >= '01JAN2024'd then period = put(seen, monyy7.);
  else period = 'before';
  day_one = mdy(month(seen), 1, year(seen));
  format month_end next_quarter same_day day_one date9.;
run;
