from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.ml.classification import NaiveBayes
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("TrainSentimentModel") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Dataset nhỏ đủ để demo — positive=1, negative=0, neutral=2
data = [
    # Positive
    ("I love this product, it is amazing and wonderful", 1),
    ("Excellent quality, very happy with my purchase", 1),
    ("Great experience, highly recommend to everyone", 1),
    ("Fantastic service and outstanding performance", 1),
    ("Best product ever, absolutely love it so much", 1),
    ("Perfect quality and super fast delivery today", 1),
    ("Wonderful experience, will definitely buy again", 1),
    ("Amazing product, exceeded all my expectations", 1),
    ("Very satisfied, great value for the money spent", 1),
    ("Outstanding quality, really happy with this", 1),
    ("Brilliant product works perfectly every time", 1),
    ("Superb quality and excellent customer service", 1),

    # Negative
    ("This is terrible, worst product I have ever bought", 0),
    ("Very disappointed, poor quality and bad service", 0),
    ("Horrible experience, completely waste of money", 0),
    ("Awful product, broke after one day of using it", 0),
    ("Worst purchase ever, totally not recommended", 0),
    ("Very bad quality, extremely disappointed overall", 0),
    ("Terrible service, never buying from here again", 0),
    ("Disgusting product, arrived damaged and broken", 0),
    ("Complete garbage, stopped working immediately", 0),
    ("Dreadful quality, absolute waste of my money", 0),
    ("Pathetic product, customer service was useless", 0),
    ("Appalling experience, do not buy this product", 0),

    # Neutral
    ("The product arrived on time as expected today", 2),
    ("It works as described in the product listing", 2),
    ("Average quality, neither good nor bad overall", 2),
    ("Package was delivered yesterday in the morning", 2),
    ("Product is okay, nothing special about it", 2),
    ("Standard quality product, does what it should", 2),
    ("Received the item, matches the description given", 2),
    ("Product functions normally as per specification", 2),
    ("Delivery was on schedule and packaging was fine", 2),
    ("Item is acceptable, meets basic requirements", 2),
    ("Normal product, works as expected nothing more", 2),
    ("Decent product, average in all aspects overall", 2),
]

df = spark.createDataFrame(data, ["text", "label"])

# Pipeline: Tokenize → Remove stopwords → TF → IDF → Naive Bayes
tokenizer = Tokenizer(inputCol="text", outputCol="words")

remover = StopWordsRemover(inputCol="words", outputCol="filtered")

hashingTF = HashingTF(inputCol="filtered", outputCol="rawFeatures", numFeatures=1000)

idf = IDF(inputCol="rawFeatures", outputCol="features")

nb = NaiveBayes(featuresCol="features", labelCol="label", smoothing=1.0)

pipeline = Pipeline(stages=[tokenizer, remover, hashingTF, idf, nb])

# Train
model = pipeline.fit(df)

# Quick eval
predictions = model.transform(df)
correct = predictions.filter(col("prediction") == col("label")).count()
total = predictions.count()
print(f"\nTraining accuracy: {correct}/{total} = {correct/total:.2%}\n")

# Save model — Spark streaming job sẽ load từ đây
model.save("/tmp/sentiment_model")
print("Model saved to /tmp/sentiment_model")

spark.stop()