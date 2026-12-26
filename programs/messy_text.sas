/* Numbers and dates that arrive as text.
   Watch out: text that is not a number becomes missing and does not stop the program. */
/* input raw: row_id 8 key, amount_text $10, day_text $10, us_date $10, code $4 */

data messy_text;
  set raw;
  amount = input(amount_text, comma10.);
  plain = input(amount_text, 10.);
  day = input(day_text, yymmdd10.);
  other_day = input(us_date, mmddyy10.);
  if missing(amount) and not missing(amount_text) then bad = 1;
  else bad = 0;
  padded = put(row_id, z6.);
  shown = put(amount, 12.2);
  number = input(code, 4.) + 1;
  format day other_day date9.;
run;
