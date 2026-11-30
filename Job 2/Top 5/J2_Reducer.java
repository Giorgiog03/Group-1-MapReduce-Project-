
package JobDue;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class J2_Reducer extends MapReduceBase implements
        Reducer<Text, Text, Text, IntWritable> {

    // Mappa che contiene tutti i canali e il numero
    // dei rispettivi video distinti
    HashMap<String, Integer> mappa = new HashMap<String,Integer>();

    // Salvo l'output in una variabile di tipo OutputCollector (chè è un tipo di hadoop) per poterlo utilizzare anche in close()
    private OutputCollector<Text, IntWritable> finalOutput = null;

    public void reduce(Text key, Iterator<Text> values,

                       OutputCollector<Text, IntWritable> output,

                       Reporter reporter) throws IOException {

        /*
        key contiene il nome del canale
        values contiene gli ID dei video del canale
        */

        // Salvo il riferimento all'output. Questo output fa riferimento all' output collector del reducer cioè OutputCollector<Text, IntWritable> output. Per poterlo poi utilizzare nella close()
        finalOutput = output;

        // HashSet per eliminare i video duplicati
        HashSet<String> videoIdsHashSet = new HashSet<>();

        //popolo il set con tutti gli id dei video associati a ciascun canale evitando i doppioni grazie al set
        while (values.hasNext()) {
            videoIdsHashSet.add(values.next().toString());
        }

        // Calcolo il numero di video distinti per il canale
        int conteggioVideoIdsPerCanale = videoIdsHashSet.size();

        // Inserisco nella mappa il nome del canale (convertito in stringa per Java) e il numero di video (senza doppioni) in tendenza di ciascun canale
        mappa.put(key.toString(), conteggioVideoIdsPerCanale);
    }

    public void close() throws IOException {

        // Cerco i 5 canali con il maggior numero di video
        for (int i=0; i<5; i++) {

            int max = -1;
            String canaleMax = "";

            // Scorro tutte le chiavi della mappa
            for (String canale : mappa.keySet()) {

                // Recupero il count associato al canale
                int numeroVideo = mappa.get(canale);
                // Massimo
                if (numeroVideo > max) {
                    max = numeroVideo;
                    // Memorizzo il nome del canale
                    canaleMax = canale;
                }
            }

            // Emetto e memorizzo il canale con il conteggio maggiore di video
            finalOutput.collect(new Text(canaleMax),
                    new IntWritable(max));

            // Rimuovo il canale appena trovato dalla mappa
            // per poter cercare il prossimo massimo
            mappa.remove(canaleMax);
        }
    }
}
