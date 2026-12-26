/* Cleans names and codes.
   Watch out: a text variable is as long as its declaration, so `||` keeps the blanks in the middle. */
/* input people: person_id 8 key, full_name $20, code $10, city $8 */

data names_and_codes;
  set people;
  length initials $4 tag $24;
  last_name = scan(full_name, 1, ',');
  first_name = left(scan(full_name, 2, ','));
  initials = upcase(substr(first_name, 1, 1)) || upcase(substr(last_name, 1, 1));
  clean = compress(code, '-. ');
  area = substr(code, 1, 2);
  rest = substr(code, 3);
  glued = city || '|' || code;
  tidy = trim(city) || '|' || strip(code);
  tag = catx('-', city, area, person_id);
  dashes = index(code, '-');
  size = length(code);
  plain = tranwrd(code, '-', '');
  same = lowcase(code) = 'a-b-c';
run;
