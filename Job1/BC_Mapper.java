package bestcategory;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;
public class BC_Mapper extends Mapper<LongWritable, Text, Text, Text>
 {
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        try {
            String[] values = value.toString().split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
            if (values.length < 10) {
                return;
            }
            String idVideo = values[0];
            if (idVideo.isEmpty()) {
                return;
            }
            String videoCategory = values[4];
            if (videoCategory.isEmpty()) {
                return;
            }
            String views = values[7];
            if (views.isEmpty()) {
                return;
            }

            context.write(new Text(videoCategory), new Text(idVideo + "," + views));
        } catch (Exception e) {
        }
    }
}