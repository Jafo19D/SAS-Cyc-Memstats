/* mock inputs: the usage table from the earlier step and the price_index lookup
   (originally pulled over ODBC). Same column names as the original. */
%let y=26;
%let m=01;
data u_&y.&m.;
  do acct_num=1 to 6;
    price_in=100*(1+mod(acct_num,4)); output;
  end;
run;
data price_index;
  input price_in pindex $30.;
  datalines;
100 Standard ADSL 12M type1
200 Flet's ADSL Plan
300 5hr/\980/Std
300 5hr/\980/Std
;
run;

proc sort data=u_&y.&m.;
  by price_in;
run;

proc sort nodupkey data=price_index;
  by  price_in;
run;

proc print data=price_index;
run;


data u_&y.&m.;
  merge u_&y.&m.(in=a) price_index(in=b);
  by price_in;
  if a;
  
  if a and not b then pindex='Other';
  
  pindex2=pindex;
run;

proc freq data=u_&y.&m.;
  tables pindex pindex2;
run;



data u_&y.&m.;
  merge u_&y.&m.(in=a) price_index(in=b);
  by price_in;

  
  if a and not b then pindex='Other';
  
  pindex2=pindex;
  
  if a;
  
  if pindex not in ('5hr/\980/Std','Unltd/\1980/Std','1hr/\280/Std','Unltd/\980/Prov','5hr/\480/Prv',
                    '15/\1900/Std','ADSL type1 4150','12hr/\1480/Std','UUP 1year','Unlimited/\ 1039/ Ac',
					'ADSL type 1 3480','Komi Komi 10 Hours','Komi Komi 3 Hours',"Flets ADSL 1980",
					"Flets ADSL 1650",'ADSL 12M type1 4150', "Flets 3M free 1980","All-in-one ADSL 12M ",
					"Standard ADSL 12M ka","B Flet's Plan","Flet's ADSL Plan","All-in-one ADSL 24M"
					"ADSL 12M type2 5900","ADSL type2 5900","Flet's ADSL Plan Kar","Flet's ADSL Plan 1650",
					"Flet's ADSL Plan 165", "Flets Campaign", "B Flets Plan Kari","All-in-one ADSL 40M",
					"All-in-one ADSL 8M T","Std Unlimited Plan 2","Prov 5hr Plan 504yen","Prov Unlimited Plan",
                    "Gakuwari Plan 1040ye","Komi Komi 10hr Plan","Komi Komi 3hr Plan 1","Nenwari Plan 1871yen",
                    "Std 12hr Plan 1554ye","Std 1hr Plan 294yen","Std 5hr Plan 1029yen","UUP Berlitz") 
                    then pindex='Other';
					
  if index(upcase(pindex2),'STANDARD ADSL 12M') > 0 then pindex='Standard ADSL 12M';
  else if index(upcase(pindex2),'STANDARD ADSL 24M') > 0 then pindex='Standard ADSL 24M'; 
  else if index(upcase(pindex2),'STANDARD ADSL 40M') > 0 then pindex='Standard ADSL 40M'; 
  else if index(upcase(pindex2),"B FLETS'S") > 0 then pindex="B Flets"; 
  else if index(upcase(pindex2),"B FLET'S") > 0 then pindex="B Flets"; 
  else if index(upcase(pindex2),"B FLETS") > 0 then pindex="B Flets"; 
run;

proc sort data=u_&y.&m.;
  by acct_num;
run;

proc freq data=u_&y.&m.;
  tables pindex pindex2;
run;
