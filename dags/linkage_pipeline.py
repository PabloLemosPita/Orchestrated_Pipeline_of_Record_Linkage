from airflow.sdk import dag
from airflow.sdk import task
import recordlinkage
import pandas as pd


@dag
def linkage_pipeline():
    @task 
    def read_gold_data():
        gold_df = pd.read_csv("/opt/airflow/data/usuarios_gold.csv")
        return gold_df.astype(str)
    
    @task
    def read_error_data():
        error_df = pd.read_csv("/opt/airflow/data/usuarios_error.csv")
        return error_df.astype(str)

    @task
    def index_data(gold_df, error_df):
        indexer = recordlinkage.Index()
        indexer.block("sexo")
        indexed_df = indexer.index(error_df, gold_df)
        
        return indexed_df.to_list()
    

    @task
    def compare_data(indexed_data, gold_df, error_df):
        indexed_data = pd.MultiIndex.from_tuples(indexed_data)

        compare = recordlinkage.Compare()

        compare.string("nome_completo", "nome_completo", method="jarowinkler", label="score_nome")
        compare.string("estado", "estado", method="jarowinkler", label="score_estado")
        compare.string("data_nascimento", "data_nascimento", method="jarowinkler", label="score_nascimento")

        comparison_dataframe = compare.compute(indexed_data, error_df, gold_df)

        return comparison_dataframe
    
    @task
    def group_data_using_knn(comparison_dataframe):
        recordlinkage.set_option('classification.return_type', 'series')
        kmeans_classifier = recordlinkage.KMeansClassifier()
        kmeans_classifier.fit(comparison_dataframe)
        kmeans_classifier_predictions = kmeans_classifier.predict(comparison_dataframe)
        
        return kmeans_classifier_predictions
        

    extract_gold = read_gold_data()
    extract_error = read_error_data()
    index = index_data(extract_gold, extract_error)
    compare = compare_data(index, extract_gold, extract_error)
    group_prediction = group_data_using_knn(compare)

    [extract_gold, extract_error] >> index >> compare >> group_prediction

linkage_pipeline()
