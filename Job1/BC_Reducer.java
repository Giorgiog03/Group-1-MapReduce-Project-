package bestcategory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.HashSet;

public class BC_Reducer extends Reducer<Text, Text, Text, LongWritable> {
    private Map<String, Double> averageViewsMap = new HashMap<>();
    private Map<String, String> categoriesMap = new HashMap<>();
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        try {
            Set<String> videoUnici = new HashSet<>();

            for (Text val : values) {
                videoUnici.add(val.toString());
            }

            double somma = 0;
            for (String video : videoUnici) {
                String[] videoSplit = video.split(",");
                double views = Double.parseDouble(videoSplit[1]);
                somma += views;
            }

            double average = videoUnici.isEmpty() ? 0 : somma / videoUnici.size();

            averageViewsMap.put(key.toString(), average);

        } catch (Exception e) {
        }
    }
    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        URI[] cacheFiles = context.getCacheFiles();

        if (cacheFiles != null && cacheFiles.length > 0) {
            Path path = new Path(cacheFiles[0].getPath());
            File jsonFile = new File(path.getName());
            ObjectMapper mapper = new ObjectMapper();
            JsonNode root = mapper.readTree(jsonFile);
            JsonNode items = root.get("items");

            if (items != null && items.isArray()) {
                for (JsonNode item : items) {
                    String id = item.get("id").asText();
                    String title = item.get("snippet").get("title").asText();
                    categoriesMap.put(id, title);
                }
            }
        }
    }

    protected void cleanup(Context context) throws IOException, InterruptedException {
        double maxAverageViewsOverall = 0.0;
        String category = null;
        for (Map.Entry<String, Double> entry : averageViewsMap.entrySet()) {
            if (entry.getValue() > maxAverageViewsOverall) {
                maxAverageViewsOverall = entry.getValue();
                category = entry.getKey();
            }
        }
        long maxAverageRound = Math.round(maxAverageViewsOverall);
        String titoloCategoria = categoriesMap.getOrDefault(category, "Sconosciuta");
            context.write(new Text(titoloCategoria), new LongWritable(maxAverageRound));

        }
        }
