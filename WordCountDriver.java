import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCountDriver {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        
        // --- ADD THE SPLIT SIZE EXPERIMENT LINE HERE ---
        // Example: setting it to 32MB (32 * 1024 * 1024)
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 134217728L);        
        Job job = Job.getInstance(conf, "Timed Word Count");
        job.setJarByClass(WordCountDriver.class);
        job.setMapperClass(WordCountMapper.class);
        job.setReducerClass(WordCountReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // --- ADD TIMER START ---
        long startTime = System.currentTimeMillis();
        
        boolean success = job.waitForCompletion(true);
        
        // --- ADD TIMER END ---
        long endTime = System.currentTimeMillis();
        long totalTime = endTime - startTime;
        
        if (success) {
            System.out.println("Job Finished Successfully!");
            System.out.println("Total Execution Time: " + totalTime + " ms");
            System.exit(0);
        } else {
            System.exit(1);
        }
    }
}
