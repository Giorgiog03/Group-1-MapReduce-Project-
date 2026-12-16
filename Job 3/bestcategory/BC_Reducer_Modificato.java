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

public class BC_Reducer extends Reducer<Text, Text, Text, LongWritable> {
    private Map<String, Double> averageViewsMap = new HashMap<>();
    private Map<String, String> categoriesMap = new HashMap<>();

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
        String category = key.toString();
        Map<String, Long> videoUniciMap = new HashMap<>();

        for (Text val : values) {
            String[] videoSplit = val.toString().split(",");
            if (videoSplit.length == 2) {
                try {
                    String videoId = videoSplit[0];
                    long views = Long.parseLong(videoSplit[1]);

                    if (!videoUniciMap.containsKey(videoId) || views > videoUniciMap.get(videoId)) {
                        videoUniciMap.put(videoId, views);
                    }
                } catch (NumberFormatException e) {
                }
            }
        }

        double somma = 0;
        for (long views : videoUniciMap.values()) {
            somma += views;
        }

        double average = videoUniciMap.isEmpty() ? 0 : somma / videoUniciMap.size();
        averageViewsMap.put(category, average);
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

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        double maxAverageViewsOverall = -1.0;
        String bestCategory = null;

        for (Map.Entry<String, Double> entry : averageViewsMap.entrySet()) {
            if (entry.getValue() > maxAverageViewsOverall) {
                maxAverageViewsOverall = entry.getValue();
                bestCategory = entry.getKey();
            }
        }

            long maxAverageRound = Math.round(maxAverageViewsOverall);
            String titoloCategoria = categoriesMap.getOrDefault(bestCategory, "Sconosciuta");
            context.write(new Text(titoloCategoria), new LongWritable(maxAverageRound));

    }
}
