package moredislikes;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class MD_Mapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        try {
            String[] values = value.toString().split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);

            // Evita le righe incomplete o malformate
            if (values.length < 10) {
                return;
            }

            String titleVideo = values[2];
            String likesVid = values[8];
            String dislikesVid = values[9];

            if (likesVid.isEmpty() || dislikesVid.isEmpty()) {
                return;
            }

            double likes = Double.parseDouble(likesVid);
            double dislikes = Double.parseDouble(dislikesVid);

            if (dislikes > likes) {
                context.write(new Text(titleVideo), new DoubleWritable(dislikes - likes));
            }

        } catch (Exception e) {
        }
    }
}
