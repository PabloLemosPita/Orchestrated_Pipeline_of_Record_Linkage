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
        recordlinkage.set_option('classification.return_type', 'index')

        kmeans = recordlinkage.KMeansClassifier()
        kmeans.fit(comparison_dataframe)
        kmeans_group_predictions = kmeans.predict(comparison_dataframe).tolist()

        return kmeans_group_predictions
    
    @task
    def format_grouped_data(comparison_dataframe, grouped_data_multiindex, gold_df, error_df):
        PESO_NOME = 3
        PESO_NASC = 2
        PESO_ESTADO = 1
        PESO_TOTAL = PESO_NOME + PESO_NASC + PESO_ESTADO

        df_scores = comparison_dataframe.reset_index()
        df_scores.rename(columns={'level_0': 'index_Erro',
                                'level_1': 'index_Ouro'}, inplace=True)
        
        grouped_df = pd.DataFrame(grouped_data_multiindex, columns=["index_Erro", "index_Ouro"])
        
        grouped_df = grouped_df.merge(
            df_scores,
            on=["index_Erro", "index_Ouro"],
            how="left"
        )

        grouped_df = grouped_df.merge(
            error_df.reset_index().rename(columns={'index': 'index_Erro'}),
            on="index_Erro",
            suffixes=('_Erro', '_Ouro')
        ).merge(
            gold_df.reset_index().rename(columns={'index': 'index_Ouro'}),
            on="index_Ouro",
            suffixes=('_Erro', '_Ouro')
        )

        grouped_df["final_score"] = (
            grouped_df["score_nome"] * PESO_NOME +
            grouped_df["score_nascimento"] * PESO_NASC +
            grouped_df["score_estado"] * PESO_ESTADO
        ) / PESO_TOTAL

        return grouped_df
    
    @task
    def filter_grouped_df_applying_cut_point(grouped_df):
        links_df = grouped_df[grouped_df["final_score"] > 0.95]

        print(links_df[[
            "index_Erro", "index_Ouro",
            "score_nome", "score_nascimento", "score_estado",
            "final_score"
        ]].head())

        return links_df
    
    @task
    def apply_label(links_df):
        links_df["label"] = links_df.apply(
            lambda row: "VP" if str(row["CPF_Ouro"]) == str(row["CPF_Erro"]) else "FP",
            axis=1
            )

        return links_df
    
    @task
    def write_linked_data(links_df):
        links_df.to_csv("/opt/airflow/data/linked_data.csv")

        

    extract_gold = read_gold_data()
    extract_error = read_error_data()
    index = index_data(extract_gold, extract_error)
    compare = compare_data(index, extract_gold, extract_error)
    group_prediction = group_data_using_knn(compare)
    format_group_prediction = format_grouped_data(compare, group_prediction, extract_gold, extract_error)
    filter_data_with_cut_point = filter_grouped_df_applying_cut_point(format_group_prediction)
    label = apply_label(filter_data_with_cut_point)
    write = write_linked_data(label)

    [extract_gold, extract_error] >> index >> compare >> group_prediction >> format_group_prediction >> filter_data_with_cut_point >> label >> write

linkage_pipeline()
