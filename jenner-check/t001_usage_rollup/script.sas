/* mock monthly NPV file in1.cyv3 + the macro variables the original expects */
%let y=26;
%let m=01;
libname in1 "%sysfunc(pathname(work))";
data in1.cyv3&y.&m.;
  length accno 8 cyclenum 8 service_ 8 busid 8 pricidx 8 yrmo_num 8 access 8 sessions 8 totsec 8
         bus_dt 8 candate 8 can_code $2 reactdt 8
         annfee billadj ckgsrcnt commsur credit monthfee resubmit totcnt usgcnt surcre 8;
  format bus_dt candate reactdt date9.;
  do accno=1001 to 1006;
    do access=2;
      do k=1 to 2;
        cyclenum=mod(accno,28)+1; service_=2; busid=6;
        pricidx=100+mod(accno,3)*100; if accno=1006 then pricidx=400;
        yrmo_num=202601; sessions=k*3; totsec=k*1800+accno;
        bus_dt=20000+k; candate=.; can_code=''; reactdt=.;
        annfee=0; billadj=k; ckgsrcnt=0; commsur=1; credit=0; monthfee=980*k;
        resubmit=0; totcnt=980*k+1; usgcnt=k*10; surcre=0;
        output;
      end;
    end;
  end;
  drop k;
run;

/* ---- cyc_memstats.sas, lines 6-60, unchanged ---- */
proc print data=in1.cyv3&y.&m. (obs=10);
run;

proc contents data=in1.cyv3&y.&m.;
run;   
   
   
data u_&y.&m.(drop=annfee billadj ckgsrcnt commsur credit monthfee resubmit totcnt usgcnt surcre 
                   t_sess tsec );
  set in1.cyv3&y.&m. (rename=(accno=acct_num pricidx=price_in cyclenum=cycle totsec=tsec sessions=t_sess)
                       keep=accno cyclenum  service_ busid PRICIDX YRMO_NUM access sessions totsec 
					   bus_dt CANDATE CAN_CODE REACTDT  
					   annfee billadj ckgsrcnt commsur credit monthfee resubmit totcnt usgcnt surcre);

  if busid=6 and service_=2 and access=2;

  if price_in=400 then delete;										

  							
  by acct_num access bus_dt;
  retain  ;
  if first.access then do; 
      ann_fee=0;
      billadj_cent=0;
	  checksur_cent=0;
	  commsur_cent=0;
      credit_cent=0;
      monthfee_cent=0; 
	  resubmit_cent=0;
      total_cent=0;
	  usage_cent=0; 
      surcharge_credit=0;
      tot_sec=0; 
      sessions=0; 
  end;

  ann_fee+annfee;
  billadj_cent+billadj;
  checksur_cent+ckgsrcnt;
  commsur_cent+commsur;
  credit_cent+credit;
  monthfee_cent+monthfee;
  resubmit_cent+resubmit;
  total_cent+totcnt;
  usage_cent+usgcnt;
  surcharge_credit+surcre;
  tot_sec+tsec;
  sessions+t_sess;

  if last.access;
  
run;

proc print data=u_&y.&m. (obs=10);
run;
