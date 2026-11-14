"""CONF-03: characters Delta does not accept in column names."""

import pytest

from dpf.naming import INVALID_CHARACTERS, fix_name, has_invalid_characters


@pytest.mark.parametrize("char", list(INVALID_CHARACTERS))
def test_each_invalid_character_becomes_underscore(char):
    assert fix_name(f"a{char}b") == "a_b"
    assert has_invalid_characters(f"a{char}b")


def test_invalid_characters_match_the_spec():
    assert set(INVALID_CHARACTERS) == set(" ,;{}()=\n\t")


def test_a_sequence_of_invalid_characters_becomes_one_underscore():
    assert fix_name("a  b") == "a_b"
    assert fix_name("amount (R$), net") == "amount_R$_net"
    assert fix_name("(total)") == "_total_"


def test_case_accents_and_other_characters_are_kept():
    assert fix_name("Sale Date") == "Sale_Date"
    assert fix_name("Descrição-Ação.1") == "Descrição-Ação.1"
    assert not has_invalid_characters("Descrição-Ação.1")


def test_valid_name_is_unchanged():
    assert fix_name("customer_id") == "customer_id"
    assert not has_invalid_characters("customer_id")
