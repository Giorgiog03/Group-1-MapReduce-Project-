
package JobDue;

import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class J2_Mapper extends MapReduceBase implements
        Mapper<LongWritable, Text, Text, Text> {

    /*
    LongWritable: posizione in byte dell' inizio riga nel file
    Text: contenuto della riga in ingresso
    Text: chiave in uscita (in questo caso nome del canale)
    Text: valore in uscita, (in questo caso ID del video)
    */

    //regex per riconoscere un campo CSV che abbia virgolette o no
    //
    private static final String campo =
            "(?:\"(?:[^\"]|\"\")*\"|[^\",]*)";

    // la variabile campo considera anche le virgolette ai lati

    //il gruppo non è catturante perchè c'è ?: dopo la parentesi
    // Regex per riconoscere le prime quattro colonne
    // del dataset YouTube
    private static final Pattern csv_pattern_campi_regex = Pattern.compile(
            "^([A-Za-z0-9_-]{11})," +  "\\d{2}\\.\\d{2}\\.\\d{2},"   + campo + ","  +  "("+ campo + ")," );
                                    //dobbiamo fare in modo che le parentesi entrino a far parte della stringa dell'espressione regolare
/*
Pattern.compile(stringa) da' significato a una stringa che descrive un' espressione regolare, rendendola un'espressione regolare e non del semplice testo
Il metodo compile prende in input una stringa e restituisce un oggetto di tipo Pattern

Prima parte della regex "^([A-Za-z0-9_-]{11})," Riconosce l'ID del video e la CATTURA grazie alle parentesi (creazione di capturing group)
+
Seconda parte della regex "\\d{2}\\.\\d{2}\\.\\d{2},"Riconosce la data.
+
Terza parte FIELD + ","Riconosce il titolo.
+
Quarta parte"(" + FIELD + ")," Riconosce e cattura il nome del canale.
*/
    /*
Catturanti	(ABC)	Raggruppano e catturano il contenuto
Non catturanti	(?:ABC)	Raggruppano soltanto
     */


    public void map(LongWritable key, Text value,
                    OutputCollector<Text, Text> output,
                    Reporter reporter) throws IOException {

        // Essendo che le righe che hadoop ci dà sono di tipo Text che è un tipo specifico di Hadoop, converto la riga in una stringa Java
        // così da poter usare tutti i metodi java per le stringhe (tipo il .ToString())
        String line = value.toString();


        // Creo un oggetto di tipo Matcher associando il Pattern alla riga corrente del dataset APPLICHIAMO LA REGEX ALLA LINE
        Matcher analizzatoreRiga = null;
        analizzatoreRiga = csv_pattern_campi_regex.matcher(line);


        //il metodo findcerca se esiste una porzione della stringa che soddisfa la regex
        // vede cioè se la nostra regex soddisfa almeno una parte della stringa su cui viene sovrapposta
        if (!analizzatoreRiga.find()) { //  Se non corrisponde alla regex, passo alla riga successiva con una nuova esecuz del mapper per la riga successiva
            return; //Se non trovo una corrispondenza con la mia regex, termino questa chiamata al Mapper       find() restituisce un booleano.
        }

        // Estraggo i due campi che mi interessano
        String id_video = analizzatoreRiga.group(1);
        String nome_canale = analizzatoreRiga.group(2);

        // Non tutti i campi del nome_canale hanno delle virgolette, quindi alcuni li prendo aggiungendo una coppia di virgolette, altri siccome già le hanno si rovano ad avere le doppie virgolette e quindi vanno tolte se ci sono

        if (nome_canale.startsWith("\"")) {
            nome_canale = nome_canale.replace("\"", "");
        }

        // Emetto la coppia (nome_canale, identificativo video)
        output.collect(new Text(nome_canale), new Text(id_video));
        // i tipi di varibili sono in formato hadoop
    }
}

/*
esempio d'output

SciShow	sHz6Wlc2MAI
emmymadeinjapan	jwlW1-vVBjQ
Linus Tech Tips	cDZfh5IjGv8
Vogue	VVxQ9HC2aeY
DJKhaledVEVO	SphTGtDlhHw
Life Noggin	3pCCjHDPq6U
BBCRadio1VEVO	O8hm2Ml-pA8
FBE	2TCHVvJ73kM
Kylie Minogue	_yiQHtBFYkg
 */