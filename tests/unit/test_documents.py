import random

from generator.documents import (
    cnpj_check_digits,
    cpf_check_digits,
    format_cpf,
    generate_cnpj,
    generate_cpf,
    is_valid_cnpj,
    is_valid_cpf,
)


def test_cpf_check_digits_known_example():
    # Worked example used in many tutorials: 529.982.247-25
    assert cpf_check_digits("529982247") == "25"
    assert is_valid_cpf("529.982.247-25")
    assert is_valid_cpf("52998224725")


def test_cpf_rejects_wrong_digit_and_repeated():
    assert not is_valid_cpf("52998224726")
    assert not is_valid_cpf("111.111.111-11")
    assert not is_valid_cpf("123")


def test_generated_cpfs_are_valid():
    rng = random.Random(1)
    for _ in range(500):
        cpf = generate_cpf(rng)
        assert len(cpf) == 11 and cpf.isdigit()
        assert is_valid_cpf(cpf)
        assert is_valid_cpf(format_cpf(cpf))


def test_cnpj_known_example():
    # 11.222.333/0001-81 is the classic textbook CNPJ
    assert cnpj_check_digits("112223330001") == "81"
    assert is_valid_cnpj("11.222.333/0001-81")
    assert not is_valid_cnpj("11.222.333/0001-82")


def test_generated_cnpjs_are_valid():
    rng = random.Random(2)
    for _ in range(200):
        assert is_valid_cnpj(generate_cnpj(rng))
