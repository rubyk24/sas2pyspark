/* Labels from PROC FORMAT.
   Watch out: `65 <- 80` leaves out 65 itself, and a missing age falls into OTHER. */
/* input members: member_id $4 key, age 8, state $2 */

proc format;
  value band 0 -< 18 = 'child' 18 - 65 = 'adult' 65 <- 120 = 'senior' other = 'unknown';
  value $region 'CA', 'OR', 'WA' = 'West' 'NY', 'NJ' = 'East' other = 'Other';
run;

data age_bands;
  set members;
  band = put(age, band.);
  region = put(state, $region.);
  select (region);
    when ('West') rate = 1.1;
    when ('East') rate = 1.2;
    otherwise rate = 1;
  end;
  if band in ('adult', 'senior') then premium = round(100 * rate + age, 0.5);
run;
