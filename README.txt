We chose Subject 3
Thibault Ng
Camille Du

Demo scenario : 
#cmd1
cd container
docker compose up -d consumer
#go to localhost:8080 and notice that we have a topic 'Insertion' with 0 message

docker compose up -d dung
docker logs dung 
#we see that the table 'data' is empty

#cmd2
psql -d postgres -U dung
dung
\c dung
\d
select count(*) from data;
#we see that they are 0 lines

#cmd1
docker compose up -d producer
#we now see that if we reapply the select from before on cmd2 lines increaments
#same with kafka-ui where messages count goes from 0 to 3267
#also if we go to consumer container we can see that it consumes from kafka and input into postgres

#cmd1 
docker compose up -d dung
#we can notice that tuples are recuperated from database and save in csv files 
#container\dung\*.csv

#gephi
#by opening gephi and cliking on 'open' in File tab and double clicking on these csv file 
#then by leaving all on default option and validating several times (next>finish>ok)
#we end up with a good graph on which we can work 