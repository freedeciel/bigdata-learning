import java.io.IOException;
import java.util.StringTokenizer;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class WordCountMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
  private Text wordToken = new Text();
  private final static IntWritable ONE = new IntWritable(1);

  @Override
  public void map(LongWritable key, Text value, Context context)
      throws IOException, InterruptedException {
    StringTokenizer tokens = new StringTokenizer(value.toString());
    while (tokens.hasMoreTokens()) {
      wordToken.set(tokens.nextToken());
      context.write(wordToken, ONE);
    }
  }
}
